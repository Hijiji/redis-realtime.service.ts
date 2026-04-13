import { IsArray, IsNotEmpty, IsNumber, IsOptional, IsString } from 'class-validator';

export class CollabJoinDto {
  @IsString()
  @IsNotEmpty()
  groupId!: string;
}

export class CollabSyncRequestDto {
  @IsString()
  @IsNotEmpty()
  groupId!: string;
}

export class ForceCooTrainingExitDto {
  @IsOptional()
  @IsString()
  groupId?: string;

  @IsOptional()
  @IsString()
  reason?: string;

  @IsOptional()
  @IsArray()
  userList?: string[];
}

export class CollabAcceptRoomDto {
  @IsString()
  @IsNotEmpty()
  groupId!: string;

  @IsString()
  @IsNotEmpty()
  trainingName!: string;

  @IsNumber()
  trainingId!: number;
}
