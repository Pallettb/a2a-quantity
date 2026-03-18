module.exports = {
  apps: [
    {
      name: "A2A Evaluator",
      script: "workers/deal_evaluator.py",
      cwd: "/root/A2A-Project",
      interpreter: "/root/A2A-Project/A2A-Project/bin/python",
      autorestart: true,
      watch: false,
      max_restarts: 20,
      restart_delay: 3000,
      env: { PYTHONUNBUFFERED: "1" },
      out_file: "/root/.pm2/logs/deal-evaluator-out.log",
      error_file: "/root/.pm2/logs/deal-evaluator-error.log",
      time: true
    }
  ]
};
