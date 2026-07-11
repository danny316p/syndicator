import { PrismaClient } from '@prisma/client';
import axios from 'axios';
import nodemailer from 'nodemailer'; // Or Twilio SMS

const prisma = new PrismaClient();

export class HeartbeatService {
  async checkAllTokens() {
    // Get all tokens expiring in the next 7 days
    const sevenDaysFromNow = new Date();
    sevenDaysFromNow.setDate(sevenDaysFromNow.getDate() + 7);

    const expiringAccounts = await prisma.account.findMany({
      where: {
        tokenExpiry: { lte: sevenDaysFromNow },
        isActive: true,
      },
      include: { user: true },
    });

    for (const account of expiringAccounts) {
      // 1. Actually ping the API to see if it's still valid
      let isValid = false;
      try {
        if (account.platform === 'instagram' || account.platform === 'facebook') {
          const res = await axios.get(`https://graph.facebook.com/v19.0/me/accounts?access_token=${account.accessToken}`);
          if (res.data) isValid = true;
        }
        // Add other platform checks (Twitter, LinkedIn)
      } catch (e) {
        isValid = false;
      }

      if (!isValid) {
        // 2. Send an urgent alert to the user
        await this.sendAlert(account.user.email, account.platform);
        
        // 3. Soft-disable the account in our DB so the worker skips it
        await prisma.account.update({
          where: { id: account.id },
          data: { isActive: false },
        });
      }
    }
  }

  private async sendAlert(email: string, platform: string) {
    // Simple email transport (use Twilio for SMS in production)
    const transporter = nodemailer.createTransport({
      host: process.env.SMTP_HOST,
      port: 587,
      auth: { user: process.env.SMTP_USER, pass: process.env.SMTP_PASS },
    });

    await transporter.sendMail({
      to: email,
      subject: `🚨 Action Required: Your ${platform} token has expired`,
      html: `<p>Your <b>${platform}</b> connection is broken. Please log in to PulseCanvas and reconnect your account to prevent posting failures.</p>
             <a href="${process.env.APP_URL}/settings">Reconnect Now</a>`,
    });
  }
}

// Run this via a cron job (e.g., node-cron) at 6:00 AM daily
