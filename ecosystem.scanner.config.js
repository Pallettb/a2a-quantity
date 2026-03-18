module.exports = {
  apps: [
    {
      name: "A2A Offers Scanner",
      script: "/root/A2A-Project/A2A-Project/bin/python",
      args: "-m src.main",
      cwd: "/root/A2A-Project",
      interpreter: "none",
      autorestart: true,
      watch: false,
      max_restarts: 20,
      restart_delay: 3000,
      env: {
        PYTHONUNBUFFERED: "1",
        PYTHONPATH: "/root/A2A-Project",
        WORKER_ROLE: "scanner_multi",
        OFFERS_ENABLED: "1",
        FEES_ENABLED: "0"
      },
      out_file: "/root/.pm2/logs/spapi-offers-scanner-out.log",
      error_file: "/root/.pm2/logs/spapi-offers-scanner-error.log",
      time: true
    }
  ]
};