import { Injectable, NestMiddleware } from '@nestjs/common';
import { randomUUID } from 'node:crypto';
import { NextFunction, Request, Response } from 'express';
import { CORRELATION_HEADER, runWithCorrelationId } from '../correlation-id';

@Injectable()
export class CorrelationIdMiddleware implements NestMiddleware {
  use(req: Request, res: Response, next: NextFunction): void {
    const incoming = req.header(CORRELATION_HEADER)?.trim() || randomUUID();
    runWithCorrelationId(incoming, () => {
      res.setHeader(CORRELATION_HEADER, incoming);
      (req as Request & { correlationId?: string }).correlationId = incoming;
      next();
    });
  }
}
