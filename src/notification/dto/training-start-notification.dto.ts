import { Type } from 'class-transformer';
import { ArrayNotEmpty, IsArray, IsInt, IsOptional, IsString } from 'class-validator';

export class TrainingStartNotificationDto {
  @IsString()
  userId!: string;

  @Type(() => Number)
  @IsInt()
  trainingId!: number;

  @Type(() => Number)
  @IsInt()
  courseId!: number;

  @Type(() => Number)
  @IsInt()
  stepId!: number;

  @IsString()
  trainingMode!: string;

  @IsArray()
  @ArrayNotEmpty()
  @IsString({ each: true })
  adminUserIds!: string[];

  @IsOptional()
  @IsString()
  eventName?: string;
}
