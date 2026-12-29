# VHS terminal demo script for amqp-in-rust
# Install VHS: https://github.com/charmbracelet/vhs
# Run: vhs docs/demo.tape

Output docs/demo.gif

Set Shell "bash"
Set FontSize 14
Set Width 1200
Set Height 700
Set Framerate 15
Set Theme "Catppuccin Mocha"
Set Padding 14
Set TypingSpeed 40ms

# 1. Start background AMQP 1.0 traffic generator (waits for port 5672 automatically)
Hide
Type "nohup bash docs/demo-traffic.sh >/dev/null 2>&1 &"
Enter
Show

# 2. Launch the zero-config AMQP 1.0 broker with real-time TUI wire inspector
Type "amqp-in-rust serve --tui"
Enter
Sleep 4s

# 3. Inspect TRANSFER frame payloads (pretty JSON + AMQP properties/annotations)
Up
Sleep 1.2s
Up
Sleep 1.2s

# 4. Filter frames live by address (`orders`)
Type "/"
Sleep 350ms
Type "orders"
Enter
Sleep 1.8s
Type "/"
Escape
Sleep 700ms

# 5. Switch to View [2]: Connections & Links (Credit / Session Window Flow X-Ray)
Type "2"
Sleep 2.6s

# 6. Switch to View [3]: Queues, Topics & Dead-Letter Queues
Type "3"
Sleep 2.6s

# 7. Return to Live Frames and quit cleanly
Type "1"
Sleep 1s
Type "q"
Sleep 500ms
