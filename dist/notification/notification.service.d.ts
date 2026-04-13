import { OnModuleDestroy } from '@nestjs/common';
import { Queue } from 'bullmq';
import IORedis from 'ioredis';
import { TrainingStartNotificationDto } from './dto/training-start-notification.dto';
export interface NotificationRecord {
    notificationId: number;
    adminUserId: string;
    eventType: string;
    status: 'UNREAD' | 'READ';
    payload: TrainingStartNotificationDto;
    createdAt: string;
    readAt?: string;
    deliveredAt?: string;
}
export declare class NotificationService implements OnModuleDestroy {
    private readonly queue;
    private readonly redis;
    private readonly notificationIdSeq;
    constructor(queue: Queue, redis: IORedis);
    private notificationKey;
    private adminUnreadKey;
    getUnreadNotifications(adminUserId: string): Promise<{
        unreadList: NotificationRecord[];
        unreadCount: number;
    }>;
    readNotification(notificationId: number, adminUserId: string): Promise<{
        notificationId: number;
        status: string;
    }>;
    publishTrainingStartNotification(data: TrainingStartNotificationDto): Promise<number[]>;
    markDelivered(notificationId: number): Promise<void>;
    onModuleDestroy(): Promise<void>;
}
