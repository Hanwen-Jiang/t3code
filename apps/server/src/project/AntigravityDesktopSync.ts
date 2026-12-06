// @effect-diagnostics nodeBuiltinImport:off - Node's built-in SQLite reads recent Antigravity conversation IDs read-only for stat polling.
import * as NodeOS from "node:os";
import * as NodeSqlite from "node:sqlite";

import {
  AntigravitySettings,
  CommandId,
  ProjectId,
  ProviderDriverKind,
  resolveProviderInstanceEnabled,
  type AgentSessionProjectCandidate,
  type ProjectTrackedFolder,
  type ProviderInstanceConfig,
  type ServerSettings,
} from "@t3tools/contracts";
import { mergeProviderInstanceEnvironment } from "@t3tools/provider-core/server/instanceEnvironment";
import { expandHomePath } from "@t3tools/provider-core/server/pathExpansion";
import { randomUuidV4 } from "@t3tools/provider-core/server/randomUuid";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { normalizeProjectPathForComparison } from "@t3tools/shared/path";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";

import { resolveAntigravityUserHome } from "../provider/Drivers/AntigravitySkills.ts";
import {
  antigravityAuthUsesBrowser,
  resolveAntigravityDataDirName,
} from "../provider/antigravityAuthSupport.ts";
import { forkParked } from "../serverActivation.ts";
import * as ServerSettingsService from "../serverSettings.ts";
import * as AgentSessionImporter from "./AgentSessionImporter.ts";
import * as AgentSessionScanner from "./AgentSessionScanner.ts";
import * as ManagedProjectFolders from "./ManagedProjectFolders.ts";
import * as ProjectService from "./ProjectService.ts";

const POLL_INTERVAL = Duration.seconds(2);
const WATCHED_RECENT_CONVERSATIONS = 20;
const decodeAntigravitySettings = Schema.decodeUnknownOption(AntigravitySettings);

export interface AntigravitySyncState {
  readonly lastSyncedByRoot: Map<string, string | null>;
  scratchLastActiveAt: string | null;
  readonly syncedTrackedFoldersByRoot: Map<string, Set<string>>;
}

export function makeAntigravitySyncState(): AntigravitySyncState {
  return {
    lastSyncedByRoot: new Map(),
    scratchLastActiveAt: null,
    syncedTrackedFoldersByRoot: new Map(),
  };
}

const resolveSharedAntigravityDirs = Effect.fn(
  "AntigravityDesktopSync.resolveSharedAntigravityDirs",
)(function* (settings: ServerSettings) {
  const path = yield* Path.Path;
  const platform = yield* HostProcess.Platform;
  const hostEnvironment = yield* HostProcess.Environment;
  const homeDir = yield* HostProcess.HomeDirectory;

  const instances: Array<ProviderInstanceConfig> = Object.entries(settings.providerInstances)
    .filter(
      ([, instance]) =>
        instance.driver === "antigravity" && resolveProviderInstanceEnabled(instance),
    )
    .map(([, instance]) => instance);
  if (!Object.hasOwn(settings.providerInstances, "antigravity")) {
    instances.push({ driver: ProviderDriverKind.make("antigravity") });
  }

  const dirs = new Set<string>();
  const dataDirName = resolveAntigravityDataDirName(true);
  for (const instance of instances) {
    const config = decodeAntigravitySettings(instance.config ?? {});
    if (
      Option.isNone(config) ||
      !config.value.shareDesktopProfile ||
      !antigravityAuthUsesBrowser(config.value.authMethod)
    ) {
      continue;
    }
    const environment = yield* mergeProviderInstanceEnvironment(
      instance.environment,
      hostEnvironment,
    ).pipe(Effect.provideService(HostProcess.HomeDirectory, homeDir));
    const configuredGeminiHome = environment.GEMINI_HOME?.trim();
    const setsHome =
      instance.environment?.some(
        (variable) =>
          variable.name === "HOME" ||
          variable.name === "USERPROFILE" ||
          variable.name === "HOMEDRIVE",
      ) ?? false;
    const resolvedUserHome =
      !setsHome && homeDir !== NodeOS.homedir()
        ? homeDir
        : resolveAntigravityUserHome(platform, environment, homeDir);
    const geminiHome = configuredGeminiHome
      ? path.resolve(expandHomePath(configuredGeminiHome, homeDir))
      : path.join(resolvedUserHome, ".gemini");
    dirs.add(path.join(geminiHome, dataDirName));
  }

  return [...dirs].toSorted();
});

function readTopConversationIds(databasePath: string): ReadonlyArray<string> {
  try {
    const database = new NodeSqlite.DatabaseSync(databasePath, { readOnly: true });
    try {
      database.exec("PRAGMA busy_timeout = 100");
      const rows = database
        .prepare(
          `SELECT conversation_id
           FROM conversation_summaries
           WHERE COALESCE(parent_conversation_id, '') = ''
           ORDER BY last_modified_time DESC
           LIMIT ?`,
        )
        .all(WATCHED_RECENT_CONVERSATIONS);
      return rows.flatMap((row) =>
        typeof row.conversation_id === "string" && row.conversation_id.trim().length > 0
          ? [row.conversation_id.trim()]
          : [],
      );
    } finally {
      database.close();
    }
  } catch {
    return [];
  }
}

const makeFingerprintReader = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const cachedIdsByDir = new Map<
    string,
    { readonly dbKey: string; readonly ids: ReadonlyArray<string> }
  >();

  const statTag = (target: string) =>
    fs.stat(target).pipe(
      Effect.map((info) => {
        const mtime = Option.match(info.mtime, {
          onNone: () => 0,
          onSome: (date) => date.getTime(),
        });
        return `${String(info.size)}:${mtime}`;
      }),
      Effect.orElseSucceed(() => "missing"),
    );

  return Effect.fn("AntigravityDesktopSync.fingerprint")(function* (dirs: ReadonlyArray<string>) {
    const parts: Array<string> = [];
    for (const dir of dirs) {
      const dbPath = path.join(dir, "conversation_summaries.db");
      const walPath = path.join(dir, "conversation_summaries.db-wal");
      const protoPath = path.join(dir, "agyhub_summaries_proto.pb");
      const [dbTag, walTag, protoTag] = yield* Effect.all(
        [statTag(dbPath), statTag(walPath), statTag(protoPath)],
        { concurrency: "unbounded" },
      );
      const dbKey = `${dbTag}|${walTag}`;
      const cached = cachedIdsByDir.get(dir);
      const ids =
        cached !== undefined && cached.dbKey === dbKey
          ? cached.ids
          : readTopConversationIds(dbPath);
      if (cached === undefined || cached.dbKey !== dbKey) {
        cachedIdsByDir.set(dir, { dbKey, ids });
      }
      const transcriptTags = yield* Effect.forEach(
        ids,
        (id) =>
          statTag(path.join(dir, "brain", id, ".system_generated", "logs", "transcript.jsonl")),
        { concurrency: "unbounded" },
      );
      parts.push(`${dir}=${dbKey}|${protoTag}|${transcriptTags.join(",")}`);
    }
    return parts.join(";");
  });
});

export const syncAntigravityDesktopOnce = Effect.fn("AntigravityDesktopSync.syncOnce")(function* (
  state: AntigravitySyncState,
) {
  const scanner = yield* AgentSessionScanner.AgentSessionScanner;
  const importer = yield* AgentSessionImporter.AgentSessionImporter;
  const projects = yield* ProjectService.ProjectService;
  const managedFolders = yield* ManagedProjectFolders.ManagedProjectFolders;

  const summary = yield* (
    scanner.scanAntigravity ??
    scanner.scan.pipe(
      Effect.map((result): AgentSessionScanner.AntigravityScanSummary => ({
        candidates: result.candidates,
        scratchLastActiveAt: null,
      })),
    )
  );

  const syncCandidate = Effect.fn("AntigravityDesktopSync.syncCandidate")(function* (
    candidate: AgentSessionProjectCandidate,
  ) {
    const candidateDigest =
      summary.digestsByRoot?.get(candidate.path) ??
      `${candidate.threadCount}:${candidate.lastActiveAt ?? ""}`;
    if (
      state.lastSyncedByRoot.has(candidate.path) &&
      state.lastSyncedByRoot.get(candidate.path) === candidateDigest
    ) {
      return;
    }
    const existing = yield* candidate.projectId
      ? projects.getById(candidate.projectId, { includeDeleted: true })
      : projects.getByWorkspaceRoot(candidate.path, { includeDeleted: true });
    if (Option.isSome(existing) && existing.value.deletedAt !== null) {
      state.lastSyncedByRoot.set(candidate.path, candidateDigest);
      return;
    }

    let projectId: ProjectId;
    let projectTrackedFolders: ReadonlyArray<ProjectTrackedFolder> = [];
    if (Option.isSome(existing)) {
      projectId = existing.value.id;
      projectTrackedFolders = existing.value.trackedFolders ?? [];
    } else {
      const id = ProjectId.make(yield* randomUuidV4);
      const bootstrapped = yield* projects
        .bootstrap({
          commandId: CommandId.make(`antigravity-sync-project:${yield* randomUuidV4}`),
          projectId: id,
          title: candidate.title,
          workspaceRoot: candidate.path,
        })
        .pipe(
          Effect.catchTags({
            ProjectConflictError: (conflict) =>
              Effect.succeed({
                project: { id: conflict.conflictingProjectId, trackedFolders: undefined },
                created: false,
              }),
          }),
        );
      projectId = bootstrapped.project.id;
      projectTrackedFolders = bootstrapped.project.trackedFolders ?? [];
    }

    const extraFolders = summary.trackedFoldersByRoot?.get(candidate.path) ?? [];
    if (extraFolders.length > 0) {
      let syncedSet = state.syncedTrackedFoldersByRoot.get(candidate.path);
      if (syncedSet === undefined) {
        syncedSet = new Set<string>();
        state.syncedTrackedFoldersByRoot.set(candidate.path, syncedSet);
      }
      const existingTracked = new Set(
        projectTrackedFolders.map((folder) => normalizeProjectPathForComparison(folder.path)),
      );
      const foldersToTrack = extraFolders.filter((folder) => {
        const key = normalizeProjectPathForComparison(folder.path);
        return !syncedSet.has(key) && !existingTracked.has(key);
      });
      for (const folder of extraFolders) {
        syncedSet.add(normalizeProjectPathForComparison(folder.path));
      }
      if (foldersToTrack.length > 0) {
        yield* projects
          .update({
            commandId: CommandId.make(`antigravity-sync-folders:${yield* randomUuidV4}`),
            projectId,
            trackFolders: foldersToTrack,
          })
          .pipe(
            Effect.catchCause((cause) =>
              Effect.logWarning("Failed to attach Antigravity workspace folders", {
                projectId,
                cause,
              }),
            ),
          );
      }
    }

    yield* importer.importRecentAgentThreads(
      { projectId },
      { sources: ["antigravity"], skipDeletedThreads: true, skipAutoTrackFolders: true },
    );
    state.lastSyncedByRoot.set(candidate.path, candidateDigest);
  });

  for (const candidate of summary.candidates) {
    yield* syncCandidate(candidate).pipe(
      Effect.catchCause((cause) =>
        Effect.logWarning("Failed to sync Antigravity desktop workspace", {
          workspace: candidate.path,
          cause,
        }),
      ),
    );
  }

  const scratchDigest = summary.scratchDigest ?? summary.scratchLastActiveAt;
  if (scratchDigest !== null && scratchDigest !== state.scratchLastActiveAt) {
    const syncedScratch = yield* managedFolders.ensureScratchProject.pipe(
      Effect.flatMap(({ projectId }) =>
        importer.importRecentAgentThreads(
          { projectId },
          { sources: ["antigravity"], skipDeletedThreads: true, skipAutoTrackFolders: true },
        ),
      ),
      Effect.as(true),
      Effect.catchCause((cause) =>
        Effect.logWarning("Failed to sync standalone Antigravity desktop chats", { cause }).pipe(
          Effect.as(false),
        ),
      ),
    );
    if (syncedScratch) {
      state.scratchLastActiveAt = scratchDigest;
    }
  }
});

export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const settingsService = yield* ServerSettingsService.ServerSettingsService;
    const readFingerprint = yield* makeFingerprintReader;
    const syncLock = yield* Semaphore.make(1);

    const changes = yield* settingsService.subscribeChanges;
    const sharedDirs = Stream.concat(Stream.fromEffect(settingsService.getSettings), changes).pipe(
      Stream.mapEffect((settings) =>
        resolveSharedAntigravityDirs(settings).pipe(
          Effect.catchCause((cause) =>
            Effect.logWarning("Failed to resolve shared Antigravity directories", { cause }).pipe(
              Effect.as([] as ReadonlyArray<string>),
            ),
          ),
        ),
      ),
      Stream.changesWith(
        (left, right) =>
          left.length === right.length && left.every((value, index) => value === right[index]),
      ),
    );

    yield* forkParked(
      Stream.runDrain(
        sharedDirs.pipe(
          Stream.switchMap((dirs) => {
            if (dirs.length === 0) return Stream.empty;
            const state = makeAntigravitySyncState();
            let lastFingerprint: string | null = null;
            const checkAndSync = syncLock.withPermits(1)(
              Effect.gen(function* () {
                const fingerprint = yield* readFingerprint(dirs);
                if (fingerprint === lastFingerprint) return;
                yield* syncAntigravityDesktopOnce(state);
                lastFingerprint = fingerprint;
              }).pipe(
                Effect.catchCause((cause) =>
                  Effect.logWarning("Failed during Antigravity desktop sync tick", { cause }),
                ),
              ),
            );
            return Stream.fromEffect(
              checkAndSync.pipe(Effect.repeat(Schedule.spaced(POLL_INTERVAL))),
            );
          }),
        ),
      ),
    );
  }),
);
