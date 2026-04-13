import { Body, Controller, Get, Param, Patch, Post } from '@nestjs/common';
import { ReadNotificationDto } from './dto/read-notification.dto';
import { TrainingStartNotificationDto } from './dto/training-start-notification.dto';
import { NotificationService } from './notification.service';

@Controller('notification')
export class NotificationController {
  constructor(private readonly notificationService: NotificationService) {}

  @Post('training-start')
  async publishTrainingStartNotification(
    @Body() dto: TrainingStartNotificationDto,
  ) {
    const notificationIds =
      await this.notificationService.publishTrainingStartNotification(dto);

    return {
      notificationIds,
      count: notificationIds.length,
    };
  }

  @Get('unread/:adminUserId')
  async getUnreadNotifications(@Param('adminUserId') adminUserId: string) {
    return this.notificationService.getUnreadNotifications(adminUserId);
  }

  @Patch('read/:notificationId')
  async readNotification(
    @Param('notificationId') notificationId: string,
    @Body() dto: ReadNotificationDto,
  ) {
    return this.notificationService.readNotification(
      Number(notificationId),
      dto.adminUserId,
    );
  }
}
