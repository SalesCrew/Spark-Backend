import net from "node:net";
import type { PGlite } from "@electric-sql/pglite";
import postgres from "postgres";

const SSL_REQUEST = 80877103;
const TERMINATE = 88;
// AuthenticationOk + ReadyForQuery (idle)
const SESSION_READY = Buffer.from([82, 0, 0, 0, 8, 0, 0, 0, 0, 90, 0, 0, 0, 5, 73]);

/**
 * Serves an in-memory PGlite over loopback so tests use the production driver (postgres.js).
 * PGlite reports a violated index as `constraint`, postgres.js as `constraint_name`; only the real driver shows that.
 */
export async function connectPostgresDriver(pg: PGlite) {
  let queue = Promise.resolve();
  const server = net.createServer((socket) => {
    let started = false;
    let buffer = Buffer.alloc(0);
    const drain = async () => {
      if (!started) {
        if (buffer.length < 8) return;
        const length = buffer.readInt32BE(0);
        if (buffer.length < length) return;
        const isSslRequest = buffer.readInt32BE(4) === SSL_REQUEST;
        buffer = buffer.subarray(length);
        if (isSslRequest) { socket.write("N"); return; }
        started = true;
        socket.write(SESSION_READY);
      }
      while (buffer.length >= 5) {
        const length = 1 + buffer.readInt32BE(1);
        if (buffer.length < length) return;
        const message = buffer.subarray(0, length);
        buffer = buffer.subarray(length);
        if (message[0] === TERMINATE) { socket.end(); return; }
        socket.write(await pg.execProtocolRaw(new Uint8Array(message)));
      }
    };
    socket.on("error", () => undefined);
    socket.on("data", (chunk: Buffer) => {
      queue = queue
        .then(() => { buffer = Buffer.concat([buffer, chunk]); return drain(); })
        .catch((error: Error) => { socket.destroy(error); });
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as net.AddressInfo;
  const sql = postgres({ host: "127.0.0.1", port, database: "synthetic", username: "synthetic", password: "synthetic", ssl: false, max: 1, prepare: false, fetch_types: false });
  return {
    sql,
    close: async () => {
      await sql.end({ timeout: 1 });
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}
