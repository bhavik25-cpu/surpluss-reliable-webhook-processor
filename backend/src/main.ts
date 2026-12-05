import "reflect-metadata";
import { Body, Controller, Get, HttpCode, HttpException, HttpStatus, Injectable, Module, Param, Post } from "@nestjs/common";
import { NestFactory } from "@nestjs/core";
import { Pool, PoolClient } from "pg";
import { randomUUID } from "node:crypto";

const pool = new Pool({ connectionString: process.env.DATABASE_URL, ssl: process.env.DATABASE_URL?.includes("render.com") ? { rejectUnauthorized: false } : undefined, max: 10 });
const maxAttempts = Number(process.env.MAX_ATTEMPTS ?? 5);
const baseBackoffMs = Number(process.env.BASE_BACKOFF_MS ?? 1000);
const leaseMs = Number(process.env.LEASE_MS ?? 15000);
const log = (level: string, message: string, fields: Record<string, unknown> = {}) =>
  console.log(JSON.stringify({ level, message, timestamp: new Date().toISOString(), ...fields }));

@Controller()
class WebhookController {
  @Get("health")
  health() { return { status: "ok" }; }

  @Post("webhooks")
  @HttpCode(202)
  async ingest(@Body() body: any) {
    const eventId = body?.eventId ?? body?.event_id;
    if (typeof eventId !== "string" || !eventId.trim() || !body?.orderId && !body?.order_id) {
      throw new HttpException("eventId and orderId are required", HttpStatus.BAD_REQUEST);
    }
    const result = await pool.query(
      `INSERT INTO webhook_events(event_id,payload,max_attempts)
       VALUES($1,$2,$3) ON CONFLICT(event_id) DO NOTHING RETURNING event_id,status`,
      [eventId, body, maxAttempts]
    );
    const existing = result.rowCount ? result.rows[0] : (await pool.query(
      "SELECT event_id,status FROM webhook_events WHERE event_id=$1", [eventId]
    )).rows[0];
    return { accepted: true, duplicate: !result.rowCount, eventId: existing.event_id, status: existing.status };
  }

  @Get("events")
  async list() {
    const result = await pool.query(`
      SELECT e.event_id AS "eventId", e.payload, e.status,
             e.total_attempts AS "attemptCount", e.attempts_in_cycle AS "attemptsInCycle",
             e.last_error AS "lastError", e.created_at AS "createdAt",
             COALESCE(json_agg(json_build_object(
               'attemptNumber',a.attempt_number,'workerId',a.worker_id,'startedAt',a.started_at,
               'finishedAt',a.finished_at,'result',a.result,'error',a.error
             )) FILTER (WHERE a.id IS NOT NULL), '[]') AS attempts
      FROM webhook_events e LEFT JOIN webhook_attempts a ON a.event_id=e.event_id
      GROUP BY e.id ORDER BY e.created_at DESC LIMIT 200`);
    return result.rows;
  }

  @Post("events/:eventId/retry")
  @HttpCode(202)
  async retry(@Param("eventId") eventId: string) {
    const result = await pool.query(`
      UPDATE webhook_events SET status='pending', attempts_in_cycle=0,
        next_attempt_at=NOW(), locked_by=NULL, locked_until=NULL, last_error=NULL, updated_at=NOW()
      WHERE event_id=$1 AND status='failed' RETURNING event_id`, [eventId]);
    if (!result.rowCount) throw new HttpException("Event not found or not permanently failed", HttpStatus.CONFLICT);
    return { accepted: true, eventId, status: "pending" };
  }
}
@Module({ controllers: [WebhookController] })
class AppModule {}

async function runWorker() {
  const workerId = process.env.WORKER_ID ?? `worker-${process.pid}-${randomUUID().slice(0,8)}`;
  log("info", "worker started", { workerId });
  for (;;) {
    let client: PoolClient | undefined;
    try {
      client = await pool.connect();
      await client.query("BEGIN");
      const claimed = await client.query(`
        SELECT * FROM webhook_events
        WHERE (status='pending' AND next_attempt_at <= NOW())
           OR (status='processing' AND locked_until < NOW())
        ORDER BY next_attempt_at, created_at
        FOR UPDATE SKIP LOCKED LIMIT 1`);
      if (!claimed.rowCount) {
        await client.query("COMMIT");
        client.release(); client = undefined;
        await new Promise(r => setTimeout(r, 500));
        continue;
      }
      const event = claimed.rows[0];
      const attemptNumber = Number(event.total_attempts) + 1;
      await client.query(`
        UPDATE webhook_events SET status='processing', attempts_in_cycle=attempts_in_cycle+1,
          total_attempts=total_attempts+1, locked_by=$2,
          locked_until=NOW()+($3::text || ' milliseconds')::interval, updated_at=NOW()
        WHERE event_id=$1`, [event.event_id, workerId, leaseMs]);
      const attempt = await client.query(`
        INSERT INTO webhook_attempts(event_id,attempt_number,worker_id)
        VALUES($1,$2,$3) RETURNING id`, [event.event_id, attemptNumber, workerId]);
      await client.query("COMMIT");
      client.release(); client = undefined;

      const payload = event.payload as any;
      const simulation = String(payload.simulate ?? payload.failureMode ?? "ok");
      let failure: string | null = null;
      if (simulation === "always_fail") failure = "Simulated permanent failure";
      else if (simulation.startsWith("fail_then_succeed:")) {
        const n = Number(simulation.split(":")[1] ?? 1);
        if (Number(event.attempts_in_cycle) + 1 <= n) failure = "Simulated transient failure";
      } else if (simulation.startsWith("slow:")) {
        await new Promise(r => setTimeout(r, Math.max(0, Number(simulation.split(":")[1]) || 0)));
      }

      const finish = await pool.connect();
      try {
        await finish.query("BEGIN");
        if (!failure) {
          const orderId = String(payload.orderId ?? payload.order_id);
          await finish.query(`
            INSERT INTO processed_orders(order_id,event_id)
            VALUES($1,$2) ON CONFLICT(event_id) DO NOTHING`, [orderId, event.event_id]);
          await finish.query(`
            UPDATE webhook_events SET status='succeeded',locked_by=NULL,locked_until=NULL,
              last_error=NULL,updated_at=NOW() WHERE event_id=$1`, [event.event_id]);
          await finish.query("UPDATE webhook_attempts SET result='succeeded',finished_at=NOW() WHERE id=$1", [attempt.rows[0].id]);
        } else {
          const isFinal = Number(event.attempts_in_cycle) + 1 >= Number(event.max_attempts);
          const delay = baseBackoffMs * Math.pow(2, Math.max(0, Number(event.attempts_in_cycle)));
          await finish.query(`
            UPDATE webhook_events SET status=$2, next_attempt_at=NOW()+($3::text || ' milliseconds')::interval,
              locked_by=NULL,locked_until=NULL,last_error=$4,updated_at=NOW() WHERE event_id=$1`,
            [event.event_id, isFinal ? "failed" : "pending", isFinal ? 0 : delay, failure]);
          await finish.query(`
            UPDATE webhook_attempts SET result=$2,error=$3,finished_at=NOW() WHERE id=$1`,
            [attempt.rows[0].id, isFinal ? "failed" : "retrying", failure]);
        }
        await finish.query("COMMIT");
      } catch (e) { await finish.query("ROLLBACK"); throw e; }
      finally { finish.release(); }
      log(failure ? "warn" : "info", failure ?? "event processed", { workerId, eventId: event.event_id, attemptNumber });
    } catch (error) {
      if (client) { try { await client.query("ROLLBACK"); } catch {} client.release(); }
      log("error", "worker loop error", { workerId, error: String(error) });
      await new Promise(r => setTimeout(r, 1000));
    }
  }
}

async function bootstrap() {
  const mode = process.argv[2] ?? "api";
  if (mode === "worker") return runWorker();
  const app = await NestFactory.create(AppModule, { logger: false });
  app.enableCors({ origin: true });
  await app.listen(Number(process.env.PORT ?? 3001), "0.0.0.0");
  log("info", "api listening", { port: Number(process.env.PORT ?? 3001) });
}
bootstrap().catch(error => { log("fatal", "startup failed", { error: String(error) }); process.exit(1); });
