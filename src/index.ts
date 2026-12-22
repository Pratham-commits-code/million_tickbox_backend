import 'reflect-metadata';
import { Controller, Get, Module, Injectable, OnModuleInit, OnModuleDestroy } from '@nestjs/common';
import { HttpAdapterHost, NestFactory } from '@nestjs/core';
import { NestExpressApplication } from '@nestjs/platform-express';
import { resolve } from 'node:path';
import { setupWebSocketRoute } from './websocket';

@Controller('v1')
class HealthController {
    @Get('health')
    health() { return { ok: true }; }
}

@Injectable()
class BoardHub implements OnModuleInit, OnModuleDestroy {
    private stop?: () => void;
    constructor(private readonly host: HttpAdapterHost) {}
    onModuleInit() {
        this.stop = setupWebSocketRoute(this.host.httpAdapter.getHttpServer(),
            process.env.BOARD_DB || 'board.sqlite');
    }
    onModuleDestroy() { this.stop?.(); }
}

@Module({ controllers:[HealthController], providers:[BoardHub] })
class AppModule {}

async function startServer() {
    const app = await NestFactory.create<NestExpressApplication>(AppModule);
    if (process.env.WEB_ROOT) app.useStaticAssets(resolve(process.env.WEB_ROOT));
    app.enableShutdownHooks();
    await app.listen(Number(process.env.PORT || 3001), process.env.HOST || '127.0.0.1');
}

void startServer();
