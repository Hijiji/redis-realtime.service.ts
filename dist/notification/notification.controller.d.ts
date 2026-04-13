import { ReadNotificationDto } from './dto/read-notification.dto';
import { TrainingStartNotificationDto } from './dto/training-start-notification.dto';
import { NotificationService } from './notification.service';
export declare class NotificationController {
    private readonly notificationService;
    constructor(notificationService: NotificationService);
    publishTrainingStartNotification(dto: TrainingStartNotificationDto): Promise<{
        notificationIds: number[];
        count: number;
    }>;
    getUnreadNotifications(adminUserId: string): Promise<{
        unreadList: import("./notification.service").NotificationRecord[];
        unreadCount: number;
    }>;
    readNotification(notificationId: string, dto: ReadNotificationDto): Promise<{
        notificationId: number;
        status: string;
    }>;
}
