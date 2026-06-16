// pm2 ecosystem for the HID input chain:
//
//   zknobs ─┐
//           ├─► broker ─► relay-main ─► smol6 main (ws://127.0.0.1:8889)
//   spacemouse ┘        └─ relay-side ─► smol6 side (ws://127.0.0.1:9889)
//
// The smol6 Electron windows themselves are launched interactively
// (`npm run dev` / `npm run dev:side`) and are NOT managed here.
//
//   pm2 start ecosystem.config.js     # start the whole chain
//   pm2 stop  all                     # stop it
//   pm2 logs                          # tail all logs
//   pm2 logs zknobs                   # tail one service
//   pm2 save                          # remember this set for `pm2 resurrect`
//
// Producers/relays auto-reconnect, so pm2's start order is not load-bearing,
// but broker is listed first so it comes up before the rest on a cold start.

// Anaconda `paperz` env python — this is where websockets / websocket-client /
// rtmidi are installed. pm2 does not inherit the interactive shell PATH, so the
// interpreter is pinned explicitly; bare `python3` would crash on missing imports.
const PY = "/home/sness/anaconda3/envs/paperz/bin/python3";

const BROKER = "/home/sness/data/dev/broker";

const common = {
  watch: false,
  autorestart: true,
  max_restarts: 20,
  restart_delay: 1000, // back off 1s between restarts (e.g. broker not up yet)
};

module.exports = {
  apps: [
    {
      ...common,
      name: "broker",
      script: `${BROKER}/src/broker`,
      interpreter: "none", // native C binary
      cwd: BROKER,
    },
    {
      ...common,
      name: "relay-main",
      script: `${BROKER}/tools/broker-relay`,
      interpreter: PY,
      args: ["--ws-url", "ws://127.0.0.1:8889"],
      cwd: BROKER,
    },
    {
      ...common,
      name: "relay-side",
      script: `${BROKER}/tools/broker-relay`,
      interpreter: PY,
      args: ["--ws-url", "ws://127.0.0.1:9889"],
      cwd: BROKER,
    },
    {
      ...common,
      name: "zknobs",
      script: "/home/sness/github/sness23/zknobs/zknobs.py",
      interpreter: PY,
      args: ["--target", "broker://127.0.0.1:11001/input.knobs"],
      cwd: "/home/sness/github/sness23/zknobs",
    },
    {
      ...common,
      name: "spacemouse",
      script: "/home/sness/github/sness23/spacemouse/spacemouse.py",
      interpreter: PY,
      args: ["--target", "broker://127.0.0.1:11001/input.spacemouse"],
      cwd: "/home/sness/github/sness23/spacemouse",
    },
  ],
};
