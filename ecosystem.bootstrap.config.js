module.exports = {
  apps: [
    {
      name: "deal-bootstrap",
      script: "workers/bootstrap.py",
      cwd: "/root/A2A-Project",
      interpreter: "/root/A2A-Project/A2A-Project/bin/python",
      autorestart: false,
      watch: false,
      env: { PYTHONUNBUFFERED: "1" },
      out_file: "/root/.pm2/logs/deal-bootstrap-out.log",
      error_file: "/root/.pm2/logs/deal-bootstrap-error.log",
      time: true
    },
    {
      name: "deal-seed-once",
      script: "workers/seed_once.py",
      cwd: "/root/A2A-Project",
      interpreter: "/root/A2A-Project/A2A-Project/bin/python",
      autorestart: false,
      watch: false,
      env: { PYTHONUNBUFFERED: "1" },
      out_file: "/root/.pm2/logs/deal-seed-once-out.log",
      error_file: "/root/.pm2/logs/deal-seed-once-error.log",
      time: true
    }
  ]
};
