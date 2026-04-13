import { IsString } from 'class-validator';

export class ReadNotificationDto {
  @IsString()
  adminUserId!: string;
}
