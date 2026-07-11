import { Request, Response } from 'express';
import { SchedulerService } from '../services/scheduler.service';

const scheduler = new SchedulerService();

export const createBulkSchedule = async (req: Request, res: Response) => {
  try {
    const userId = req.user.id; // From your Auth middleware
    const { imageUrls, caption, scheduledTime, daysOfWeek } = req.body;

    // Basic Validation
    if (!imageUrls || !Array.isArray(imageUrls) || imageUrls.length === 0) {
      return res.status(400).json({ error: 'At least one image URL is required' });
    }

    const result = await scheduler.scheduleBulkPosts({
      userId,
      imageUrls,
      caption,
      scheduledTimeUTC: new Date(scheduledTime), // Expects ISO string
      daysOfWeek: daysOfWeek || [0,1,2,3,4,5,6], // Default: Every day
    });

    res.status(201).json(result);
  } catch (error: any) {
    res.status(500).json({ error: error.message });
  }
};
