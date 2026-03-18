module.exports = {
  apps: [
    {
      name: "A2A Scraper",
      script: "workers/amazon_asin_scraper_worker.py",
      cwd: "/root/A2A-Project",
      interpreter: "/root/A2A-Project/A2A-Project/bin/python",
      args: "--mode once",
      cron_restart: "0 0 * * *",
      autorestart: false,
      watch: false,
      max_restarts: 20,
      restart_delay: 5000,
      env: {
        PYTHONUNBUFFERED: "1"
      },
      out_file: "/root/.pm2/logs/amazon-scraper-out.log",
      error_file: "/root/.pm2/logs/amazon-scraper-error.log",
      time: true
    }
  ]
};