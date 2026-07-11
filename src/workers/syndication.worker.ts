import { Worker, Job } from 'bullmq';
import IORedis from 'ioredis';
import { PrismaClient } from '@prisma/client';
import axios from 'axios'; // For REST APIs
import { TwitterApi } from 'twitter-api-v2'; // Specialized libs are better
import { IgApiClient } from 'instagram-private-api'; // Or use the Graph API

const prisma = new PrismaClient();
const connection = new IORedis(process.env.REDIS_URL!);

// This worker runs continuously in the background
const syndicationWorker = new Worker(
  'SyndicationQueue',
  async (job: Job) => {
    const { postId, userId } = job.data;
    console.log(`Processing post ${postId} for user ${userId}`);

    // 1. Fetch the post and user's active tokens
    const post = await prisma.scheduledPost.findUnique({
      where: { id: postId },
      include: { user: { include: { accounts: true } } },
    });

    if (!post) throw new Error(`Post ${postId} not found`);
    if (post.status === 'posted') return; // Idempotency check

    // Update status to processing
    await prisma.scheduledPost.update({
      where: { id: postId },
      data: { status: 'processing', lastAttempt: new Date() },
    });

    const accounts = post.user.accounts;
    const errors: string[] = [];

    // 2. Syndicate to each platform in parallel
    await Promise.allSettled(
      accounts.map(async (account) => {
        try {
          switch (account.platform) {
            case 'instagram':
              await postToInstagram(account.accessToken, account.platformAccountId, post.imageUrl, post.caption);
              break;
            case 'twitter':
              await postToTwitter(account.accessToken, post.imageUrl, post.caption);
              break;
            case 'linkedin':
              await postToLinkedIn(account.accessToken, account.platformAccountId, post.imageUrl, post.caption);
              break;
            case 'facebook':
              await postToFacebook(account.accessToken, account.platformAccountId, post.imageUrl, post.caption);
              break;
            case 'pinterest':
              await postToPinterest(account.accessToken, account.platformAccountId, post.imageUrl, post.caption);
              break;
          }
        } catch (error: any) {
          // We catch specific errors, but don't fail the whole job for one platform
          errors.push(`${account.platform}: ${error.message}`);
          console.error(`Failed on ${account.platform} for post ${postId}`, error);
        }
      })
    );

    // 3. Finalize the post status
    if (errors.length === accounts.length) {
      // All platforms failed
      await prisma.scheduledPost.update({
        where: { id: postId },
        data: {
          status: 'failed',
          errorLog: errors.join(' | '),
          retryCount: { increment: 1 },
        },
      });
      throw new Error(`All platforms failed for post ${postId}: ${errors.join(' | ')}`);
    } else {
      // At least one succeeded
      await prisma.scheduledPost.update({
        where: { id: postId },
        data: {
          status: 'posted',
          errorLog: errors.length > 0 ? errors.join(' | ') : null,
        },
      });
      console.log(`Post ${postId} syndicated successfully with ${errors.length} errors.`);
    }

    // 4. CRITICAL: Schedule the NEXT post for this user
    await scheduleNextPostForUser(userId);
  },
  { connection }
);

// --- Platform Posting Functions (Simplified) ---

async function postToInstagram(token: string, accountId: string, imageUrl: string, caption: string) {
  // Meta Graph API: Needs a container creation step, then publish
  const containerResponse = await axios.post(`https://graph.facebook.com/v19.0/${accountId}/media`, {
    image_url: imageUrl,
    caption: caption,
    access_token: token,
  });
  const containerId = containerResponse.data.id;

  // Publish the container
  await axios.post(`https://graph.facebook.com/v19.0/${accountId}/media_publish`, {
    creation_id: containerId,
    access_token: token,
  });
}

async function postToTwitter(token: string, imageUrl: string, caption: string) {
  // Download image to buffer (or pass URL if using v2 with media_id)
  const imageResponse = await axios.get(imageUrl, { responseType: 'arraybuffer' });
  const base64Image = Buffer.from(imageResponse.data).toString('base64');

  // Twitter v2 OAuth 2.0
  await axios.post('https://api.twitter.com/2/tweets', {
    text: caption,
    media: { media_ids: [await uploadTwitterMedia(token, base64Image)] },
  }, { headers: { Authorization: `Bearer ${token}` } });
}

async function postToLinkedIn(token: string, accountId: string, imageUrl: string, caption: string) {
  // LinkedIn requires a register upload first
  const register = await axios.post('https://api.linkedin.com/v2/assets?action=registerUpload', {
    registerUploadRequest: {
      recipes: ["urn:li:digitalmediaRecipe:feedshare-image"],
      owner: `urn:li:person:${accountId}`,
      serviceRelationships: [{ relationshipType: "OWNER", identifier: "urn:li:userGeneratedContent" }],
    },
  }, { headers: { Authorization: `Bearer ${token}` } });

  const uploadUrl = register.data.value.uploadMechanism["com.linkedin.digitalmedia.uploading.MediaUploadHttpRequest"].uploadUrl;
  const asset = register.data.value.asset;

  // Upload image to their CDN
  const imageBuffer = await axios.get(imageUrl, { responseType: 'arraybuffer' });
  await axios.put(uploadUrl, imageBuffer.data, { headers: { 'Content-Type': 'image/jpeg' } });

  // Create the feed post
  await axios.post('https://api.linkedin.com/v2/ugcPosts', {
    author: `urn:li:person:${accountId}`,
    lifecycleState: "PUBLISHED",
    specificContent: {
      "com.linkedin.ugc.ShareContent": {
        shareCommentary: { text: caption },
        shareMediaCategory: "IMAGE",
        media: [{ status: "READY", media: asset }],
      },
    },
    visibility: { "com.linkedin.ugc.MemberNetworkVisibility": "PUBLIC" },
  }, { headers: { Authorization: `Bearer ${token}` } });
}

async function postToFacebook(token: string, pageId: string, imageUrl: string, caption: string) {
  await axios.post(`https://graph.facebook.com/v19.0/${pageId}/photos`, {
    url: imageUrl,
    message: caption,
    access_token: token,
  });
}

async function postToPinterest(token: string, boardId: string, imageUrl: string, caption: string) {
  await axios.post('https://api.pinterest.com/v5/pins', {
    board_id: boardId,
    media_source: { source_type: "image_url", url: imageUrl },
    title: caption.substring(0, 100), // Pinterest has strict limits
    description: caption,
  }, { headers: { Authorization: `Bearer ${token}` } });
}

// --- Helper to schedule the next post ---
async function scheduleNextPostForUser(userId: string) {
  const nextPost = await prisma.scheduledPost.findFirst({
    where: {
      userId: userId,
      status: 'queued',
      scheduledFor: { gt: new Date() }, // In the future
    },
    orderBy: { scheduledFor: 'asc' },
  });

  if (nextPost) {
    const delayMs = nextPost.scheduledFor.getTime() - Date.now();
    if (delayMs > 0) {
      await syndicationWorker.queue.add('syndicate-post', 
        { postId: nextPost.id, userId: nextPost.userId },
        { delay: delayMs }
      );
    }
  }
}

console.log('Syndication Worker is running...');
