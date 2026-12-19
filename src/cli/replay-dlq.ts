import { SqliteEventMeshStore } from "../mesh/sqlite-store.js";

const dbPath = process.env.SQLITE_PATH ?? "./cdc-mesh.sqlite";
const eventId = process.argv[2];

const store = new SqliteEventMeshStore(dbPath);
try {
  if (!eventId || eventId === "--list") {
    console.log(JSON.stringify(store.listDlq(100), null, 2));
  } else {
    const ok = store.replayDlqEvent(eventId);
    console.log(JSON.stringify({ eventId, replayed: ok }));
    process.exitCode = ok ? 0 : 1;
  }
} finally {
  store.close();
}
