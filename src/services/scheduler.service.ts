import { PrismaClient } from '@prisma/client';
import { Queue } from 'bullmq';
import IORedis from 'ioredis';

const prisma = new PrismaClient();
const connection = new IORedis(process.env.REDIS_URL!);

// Our main Posting Queue
const postingQueue = new Queue('SyndicationQueue', { connection });

interface BulkScheduleInput {
  userId: string;
  imageUrls: string[];
  caption: string;
  scheduledTimeUTC: Date; // e.g., "2026-07-11T13:00:00.000Z"
  daysOfWeek: number[]; // [1,2,3,4,5] for Mon-Fri
}

export class SchedulerService {
  
  async scheduleBulkPosts(input: BulkScheduleInput) {
    const { userId, imageUrls, caption, scheduledTimeUTC, daysOfWeek } = input;
    const postsToCreate = [];

    // 1. Create DB records
    for (let i = 0; i < imageUrls.length; i++) {
      const postDate = new Date(scheduledTimeUTC);
      // Add i days to the base date
      postDate.setDate(postDate.getDate() + i);

      // Check if the calculated day is in the allowed days of week
      const dayOfWeek = postDate.getUTCDay(); // 0 = Sunday
      if (!daysOfWeek.includes(dayOfWeek)) {
        // If it's Saturday/Sunday and we only post weekdays, skip or shift.
        // For simplicity, we'll just skip scheduling it.
        continue;
      }

      const dbPost = await prisma.scheduledPost.create({
        data: {
          userId: input.userId,
          imageUrl: imageUrls[i],
          caption: caption,
          scheduledFor: postDate,
          status: 'queued',
        },
      });

      postsToCreate.push(dbPost);
    }

    // 2. Push ONLY the immediate next post to Redis to keep the queue lean
    // We use a "Delayed" job in BullMQ
    const nextPost = postsToCreate[0]; 
    if (nextPost) {
      const delayMs = nextPost.scheduledFor.getTime() - Date.now();
      
      // Only add to Redis if it's scheduled for the future
      if (delayMs > 0) {
        await postingQueue.add(
          'syndicate-post',
          { postId: nextPost.id, userId: nextPost.userId },
          { 
            delay: delayMs, // BullMQ handles the waiting
            attempts: 3,
            backoff: { type: 'exponential', delay: 60000 } // Retry in 1min, 2min, 4min
          }
        );
        console.log(`Scheduled Post ${nextPost.id} in ${delayMs}ms`);
      } else {
        // If it's in the past, process immediately
        await postingQueue.add('syndicate-post', { postId: nextPost.id, userId: nextPost.userId });
      }
    }

    return { scheduled: postsToCreate.length };
  }

  // We also need a "Catch-up" cron that runs every hour to ensure 
  // missed posts (due to server restarts) are pushed to Redis.
  async catchUpMissedPosts() {
    const now = new Date();
    const oneHourAgo = new Date(now.getTime() - 60 * 60 * 1000);

    const missedPosts = await prisma.scheduledPost.findMany({
      where: {
        scheduledFor: { lte: now, gte: oneHourAgo },
        status: 'queued',
      },
    });

    for (const post of missedPosts) {
      await postingQueue.add('syndicate-post', { postId: post.id, userId: post.userId });
      console.log(`Catch-up: Queued missed post ${post.id}`);
    }
  }
}
