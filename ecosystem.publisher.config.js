module.exports = {
  apps: [
    {
      name: "A2A Publisher",
      script: "workers/discord_publisher.py",
      cwd: "/root/A2A-Project",
      interpreter: "/root/A2A-Project/A2A-Project/bin/python",
      autorestart: true,
      watch: false,
      max_restarts: 20,
      restart_delay: 3000,
      env: { PYTHONUNBUFFERED: "1" },
      out_file: "/root/.pm2/logs/discord-publisher-out.log",
      error_file: "/root/.pm2/logs/discord-publisher-error.log",
      time: true
    }
  ]
};
