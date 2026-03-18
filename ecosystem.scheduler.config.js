module.exports = {
  apps: [
    {
      name: "A2A Scheduler",
      script: "workers/recheck_scheduler.py",
      cwd: "/root/A2A-Project",
      interpreter: "/root/A2A-Project/A2A-Project/bin/python",
      autorestart: true,
      watch: false,
      max_restarts: 20,
      restart_delay: 5000,
      env: {
        PYTHONUNBUFFERED: "1",
        PYTHONPATH: "/root/A2A-Project"
      },
      out_file: "/root/.pm2/logs/recheck-scheduler-out.log",
      error_file: "/root/.pm2/logs/recheck-scheduler-error.log",
      time: true
    }
  ]
};