taskkill /F /IM python.exe 2>&1 | Out-Null
Start-Process powershell -ArgumentList '-NoExit', '-Command', 'cd C:\Users\MPatt\open-scada; .\venv\Scripts\Activate.ps1; python broker_sim.py'
Start-Process powershell -ArgumentList '-NoExit', '-Command', 'cd C:\Users\MPatt\open-scada; .\venv\Scripts\Activate.ps1; python virtual_plc.py'
Start-Sleep -Seconds 1
Start-Process powershell -ArgumentList '-NoExit', '-Command', 'cd C:\Users\MPatt\open-scada; .\venv\Scripts\Activate.ps1; python tag_engine.py'
Start-Sleep -Seconds 2
Start-Process 'http://127.0.0.1:8000'
