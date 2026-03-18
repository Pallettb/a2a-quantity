module.exports = {
  apps: [
    {
      name: "A2A Keepa",
      script: "workers/keepa_enricher.py",
      cwd: "/root/A2A-Project",
      interpreter: "/root/A2A-Project/A2A-Project/bin/python",
      autorestart: true,
      watch: false,
      max_restarts: 20,
      restart_delay: 900000, // 15 minutes in ms
      env: {
        PYTHONUNBUFFERED: "1",
        KEEPA_MIN_TOKENS: "800"
      },
      out_file: "/root/.pm2/logs/keepa-enricher-out.log",
      error_file: "/root/.pm2/logs/keepa-enricher-error.log",
      time: true
    }
  ]
};
