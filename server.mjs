// Vidcuts Ponte Cloud — serviço de download de vídeos do YouTube para o Vidcuts na nuvem.
import { spawn, spawnSync } from "node:child_process";
import { randomBytes, randomUUID, timingSafeEqual } from "node:crypto";
import { createReadStream, existsSync, mkdtempSync, readdirSync, rmSync, statSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { delimiter, join } from "node:path";

export const VERSION = "2.0.0";
const PORT = Number(process.env.PORT || 4417);
const DEFAULT_ORIGINS = ["https://vidcuts.vercel.app", "http://localhost:3000"];
const HOSTS = new Set(["youtube.com", "www.youtube.com", "m.youtube.com", "music.youtube.com", "youtu.be"]);
const MAX_JOBS = 4;
const JOB_TTL = 30 * 60 * 1000;
const PREFIX = "vidcuts-cloud-";
const REFUSED = /HTTP Error 403/;
const RETRIES = [2000, 6000];

export function canonicalUrl(input) {
  if (typeof input !== "string" || input.length > 500) return null;
  let u;
  try {
    u = new URL(input.trim());
  } catch {
    return null;
  }
  if (!["https:", "http:"].includes(u.protocol) || !HOSTS.has(u.hostname) || u.username || u.port) return null;
  const parts = u.pathname.split("/").filter(Boolean);
  let id = null;
  if (u.hostname === "youtu.be") id = parts[0];
  else if (parts[0] === "watch") id = u.searchParams.get("v");
  else if (["shorts", "live", "embed"].includes(parts[0])) id = parts[1];
  return id && /^[A-Za-z0-9_-]{11}$/.test(id) ? `https://www.youtube.com/watch?v=${id}` : null;
}

export function section(start, end) {
  if (start == null && end == null) return null;
  const a = Number(start ?? 0);
  const b = Number(end);
  if (!Number.isFinite(a) || !Number.isFinite(b) || a < 0 || b <= a || b > 48 * 3600) return undefined;
  return { start: a, end: b };
}

function findBinary(name, extra = []) {
  const dirs = [...extra, ...(process.env.PATH ?? "").split(delimiter), "/opt/ytdlp/bin", "/usr/bin", "/usr/local/bin"];
  for (const d of dirs) {
    if (!d) continue;
    const file = join(d, name);
    if (existsSync(file)) return file;
  }
  return null;
}

const safeEq = (a, b) => {
  const ba = Buffer.from(String(a ?? ""));
  const bb = Buffer.from(String(b ?? ""));
  return ba.length === bb.length && ba.length > 0 && timingSafeEqual(ba, bb);
};

const friendly = (full) => {
  const errors = full.split("\n").filter((l) => l.startsWith("ERROR"));
  const log = errors.length ? errors.join("\n") : full;
  if (REFUSED.test(log)) {
    return /challenge solving failed/i.test(full)
      ? "O YouTube recusou o download porque o desafio de vídeo não foi resolvido no servidor."
      : "O YouTube recusou o download três vezes seguidas. Espere alguns minutos ou envie o arquivo de vídeo.";
  }
  if (/not a bot|Sign in to confirm/i.test(log)) {
    return "O YouTube bloqueou temporariamente o IP do servidor pedindo verificação anti-robô. Tente novamente em alguns minutos ou envie o arquivo do vídeo.";
  }
  if (/Private video/i.test(log)) return "Este vídeo é privado.";
  if (/unavailable|removed/i.test(log)) return "Este vídeo não está disponível.";
  if (/age/i.test(log) && /confirm/i.test(log)) return "Este vídeo tem restrição de idade.";
  if (/getaddrinfo|resolve|timed out|network/i.test(log)) return "Sem resposta do YouTube no servidor. Tente de novo.";
  return "Não foi possível baixar este vídeo do YouTube agora. Tente novamente ou envie o arquivo.";
};

function setupCookies() {
  const b64 = (process.env.YTDLP_COOKIES_B64 ?? "").trim();
  if (!b64) return null;
  try {
    const file = join(tmpdir(), "vidcuts-cookies.txt");
    writeFileSync(file, Buffer.from(b64, "base64"), { mode: 0o600 });
    return file;
  } catch (e) {
    console.error("Failed to decode YTDLP_COOKIES_B64:", e);
    return null;
  }
}

function main() {
  const secret = (process.env.BRIDGE_SECRET ?? "").trim();
  if (!secret) {
    console.error("BRIDGE_SECRET é obrigatório.");
    process.exit(1);
  }
  const extraOrigins = (process.env.ALLOWED_ORIGINS ?? "")
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean);
  const allowedOrigins = new Set([...DEFAULT_ORIGINS, ...extraOrigins]);

  const ytdlp = process.env.YTDLP_PATH || findBinary("yt-dlp");
  const ffmpeg = findBinary("ffmpeg");
  const cookiesFile = setupCookies();
  const proxy = (process.env.YTDLP_PROXY ?? "").trim();
  const extractorArgs = (process.env.YTDLP_EXTRACTOR_ARGS ?? "").trim();

  const jobs = new Map();

  const drop = (id) => {
    const job = jobs.get(id);
    if (!job) return;
    jobs.delete(id);
    clearTimeout(job.timer);
    if (job.child && job.child.exitCode === null) job.child.kill("SIGTERM");
    rmSync(job.dir, { recursive: true, force: true });
  };

  const keep = (id) => {
    const job = jobs.get(id);
    if (!job) return;
    clearTimeout(job.timer);
    job.timer = setTimeout(() => drop(id), JOB_TTL);
    job.timer.unref();
  };

  const run = (args, onLine, binary = ytdlp) => {
    const child = spawn(binary, args, { stdio: ["ignore", "pipe", "pipe"] });
    let out = "";
    let err = "";
    let rest = "";
    child.stdout.on("data", (d) => {
      if (!onLine) {
        out += d;
        return;
      }
      const lines = (rest + d).split("\n");
      rest = lines.pop();
      lines.forEach(onLine);
    });
    child.stderr.on("data", (d) => (err = (err + d).slice(-4000)));
    const done = new Promise((resolve) => {
      child.on("error", (e) => resolve({ ok: false, out, err: String(e) }));
      child.on("close", (exit) => resolve({ ok: exit === 0, out, err }));
    });
    return { child, done };
  };

  const base = ["--ignore-config", "--no-playlist", "--socket-timeout", "25", "--js-runtimes", `node:${process.execPath}`];
  if (cookiesFile) base.push("--cookies", cookiesFile);
  if (proxy) base.push("--proxy", proxy);
  if (extractorArgs) base.push("--extractor-args", extractorArgs);

  const startJob = (url, range) => {
    const id = randomUUID();
    const token = randomBytes(24).toString("base64url");
    const job = {
      state: "baixando",
      progress: null,
      error: null,
      token,
      dir: mkdtempSync(join(tmpdir(), PREFIX)),
      file: null,
      child: null,
      timer: null,
    };
    jobs.set(id, job);
    keep(id);

    const args = [
      ...base,
      "--newline",
      "--progress-template",
      "download:VC %(progress.downloaded_bytes)s %(progress.total_bytes,progress.total_bytes_estimate)s",
      "-f",
      "bv*[height<=1080][vcodec^=avc1]+ba[ext=m4a]/b[height<=1080][ext=mp4]/bv*[height<=1080]+ba/b",
      "--merge-output-format",
      "mp4",
      "--ffmpeg-location",
      ffmpeg,
      "-o",
      join(job.dir, "video.%(ext)s"),
      "--",
      url,
    ];

    const download = () => {
      const { child, done } = run(args, (line) => {
        keep(id);
        const m = /^VC (\d+) (\d+)/.exec(line);
        if (m && Number(m[2]) > 0) job.progress = Math.min(1, Number(m[1]) / Number(m[2]));
        else if (/^\[Merger\]/.test(line)) job.state = "juntando";
      });
      job.child = child;
      return done;
    };

    const work = async () => {
      let r = await download();
      for (const wait of RETRIES) {
        if (r.ok || !REFUSED.test(r.err) || !jobs.has(id)) break;
        console.error(`YouTube 403, retry in ${wait / 1000}s`);
        job.progress = null;
        await new Promise((done) => setTimeout(done, wait));
        if (!jobs.has(id)) return;
        for (const f of readdirSync(job.dir)) rmSync(join(job.dir, f), { force: true });
        r = await download();
      }
      if (!jobs.has(id)) return;
      let file = readdirSync(job.dir).find((f) => /^video\.(mp4|mkv|webm|mov)$/.test(f));
      if (r.ok && file && range) {
        job.state = "cortando";
        const cut = `trecho${file.slice(file.lastIndexOf("."))}`;
        const step = run(
          ["-v", "error", "-y", "-ss", String(range.start), "-to", String(range.end), "-i", join(job.dir, file), "-c", "copy", "-avoid_negative_ts", "make_zero", join(job.dir, cut)],
          null,
          ffmpeg,
        );
        job.child = step.child;
        r = await step.done;
        if (!jobs.has(id)) return;
        file = cut;
      }
      if (r.ok && file) {
        job.file = join(job.dir, file);
        job.state = "pronto";
        job.progress = 1;
      } else {
        job.state = "erro";
        job.error = friendly(r.err);
        console.error("[ponte-cloud] job error:", r.err.trim().slice(-800));
      }
    };

    work().catch((e) => {
      job.state = "erro";
      job.error = "O servidor falhou neste download.";
      console.error("[ponte-cloud] unexpected error:", String(e));
    });
    return { id, token };
  };

  const server = createServer(async (req, res) => {
    const origin = req.headers.origin;
    const setCors = () => {
      if (origin && allowedOrigins.has(origin)) {
        res.setHeader("access-control-allow-origin", origin);
        res.setHeader("vary", "Origin");
      }
    };
    const send = (status, body) => {
      setCors();
      res.writeHead(status, { "content-type": "application/json; charset=utf-8", "cache-control": "no-store" });
      res.end(JSON.stringify(body));
    };

    if (req.method === "OPTIONS") {
      if (!origin || !allowedOrigins.has(origin)) return send(403, { erro: "Origem recusada." });
      res.writeHead(204, {
        "access-control-allow-origin": origin,
        vary: "Origin",
        "access-control-allow-methods": "GET, POST, DELETE",
        "access-control-allow-headers": "content-type, x-vidcuts-codigo",
        "access-control-max-age": "600",
      });
      return res.end();
    }

    const parsedUrl = new URL(String(req.url), "http://localhost");
    const [, route, id] = parsedUrl.pathname.split("/");

    if (req.method === "GET" && route === "health") {
      return send(200, { ok: true, versao: VERSION, ytdlp: Boolean(ytdlp), ffmpeg: Boolean(ffmpeg) });
    }

    // Download direto do MP4 pelo navegador autenticado com token descartável por job.
    if (req.method === "GET" && route === "arquivo") {
      if (origin && !allowedOrigins.has(origin)) return send(403, { erro: "Origem recusada." });
      const job = id ? jobs.get(id) : null;
      const token = parsedUrl.searchParams.get("token") ?? "";
      if (!job || !safeEq(token, job.token)) return send(401, { erro: "Token de download inválido ou expirado." });
      if (!job.file || !existsSync(job.file)) return send(404, { erro: "Arquivo não encontrado." });
      setCors();
      res.writeHead(200, {
        "content-type": "video/mp4",
        "content-length": statSync(job.file).size,
        "cache-control": "no-store",
      });
      const stream = createReadStream(job.file);
      stream.on("error", () => res.destroy());
      res.on("close", () => drop(id));
      return stream.pipe(res);
    }

    const paired = safeEq(req.headers["x-vidcuts-codigo"], secret);
    if (req.method === "GET" && route === "estado") {
      return send(200, { versao: VERSION, pareado: paired, ytdlp: Boolean(ytdlp), ffmpeg: Boolean(ffmpeg) });
    }
    if (!paired) return send(401, { erro: "Autorização inválida." });

    try {
      if (req.method === "POST" && (route === "info" || route === "baixar")) {
        if (!ytdlp || !ffmpeg) return send(503, { erro: "Servidor de vídeo incompleto (falta yt-dlp ou ffmpeg)." });
        let raw = "";
        for await (const chunk of req) {
          raw += chunk;
          if (raw.length > 4096) return send(413, { erro: "Pedido grande demais." });
        }
        let body;
        try {
          body = JSON.parse(raw);
        } catch {
          return send(400, { erro: "Pedido inválido." });
        }
        const url = canonicalUrl(body?.url);
        if (!url) return send(400, { erro: "Cole o link de um vídeo do YouTube." });
        if (route === "info") {
          const r = await run([...base, "--skip-download", "--print", "%(.{id,title,duration,channel,is_live})j", "--", url]).done;
          if (!r.ok) {
            console.error("[ponte-cloud] info error:", r.err.trim().slice(-800));
            return send(502, { erro: friendly(r.err) });
          }
          const v = JSON.parse(r.out.trim().split("\n").pop());
          if (v.is_live) return send(409, { erro: "Espere a live terminar para fazer os cortes." });
          return send(200, { id: v.id, titulo: v.title, duracao: v.duration, canal: v.channel });
        }
        const range = section(body.inicio, body.fim);
        if (range === undefined) return send(400, { erro: "Trecho inválido." });
        if ([...jobs.values()].filter((j) => ["baixando", "juntando", "cortando"].includes(j.state)).length >= MAX_JOBS) {
          return send(429, { erro: "Servidor ocupado com outros downloads. Tente novamente em instantes." });
        }
        return send(202, startJob(url, range));
      }

      const job = id ? jobs.get(id) : null;
      if (route === "download" && !job) return send(404, { erro: "Download não encontrado." });
      if (job) keep(id);
      if (route === "download" && req.method === "GET") {
        return send(200, { estado: job.state, progresso: job.progress, erro: job.error });
      }
      if (route === "download" && req.method === "DELETE") {
        drop(id);
        return send(200, { ok: true });
      }
      return send(404, { erro: "Rota não encontrada." });
    } catch (e) {
      console.error("[ponte-cloud] route error:", String(e));
      if (!res.headersSent) send(500, { erro: "O servidor falhou neste pedido." });
    }
  });

  server.listen(PORT, "0.0.0.0", () => {
    for (const d of readdirSync(tmpdir())) if (d.startsWith(PREFIX)) rmSync(join(tmpdir(), d), { recursive: true, force: true });
    console.log(`Vidcuts Ponte Cloud ${VERSION} listening on 0.0.0.0:${PORT}`);
    if (ytdlp) console.log(`yt-dlp ${spawnSync(ytdlp, ["--version"], { encoding: "utf8" }).stdout?.trim() ?? ""}`);
    if (ffmpeg) console.log("ffmpeg ready");
  });

  for (const s of ["SIGINT", "SIGTERM"]) {
    process.on(s, () => {
      for (const id of [...jobs.keys()]) drop(id);
      server.close(() => process.exit(0));
    });
  }
}

main();
