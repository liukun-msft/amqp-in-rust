# VHS terminal demo script for amqp-in-rust
# Install VHS: https://github.com/charmbracelet/vhs
# Run: vhs docs/demo.tape

Output docs/demo.gif

Set Shell "bash"
Set FontSize 14
Set Width 1280
Set Height 760
Set Theme "Catppuccin Mocha"
Set Padding 16
Set TypingSpeed 45ms

# 1. Start background traffic generator after broker boots
Hide
Type "nohup bash -c 'sleep 2.2; for i in 1 2 3 4 5; do amqp-in-rust send --to orders --subject order.created --prop env=dev --message \"{\\\"order_id\\\":10\$i,\\\"amount\\\":49.99}\"; sleep 0.35; done; amqp-in-rust recv --from orders --count 3 >/dev/null; amqp-in-rust send --to topic://events --message \"service-ready\" --count 2' >/dev/null 2>&1 &"
Enter
Show

# 2. Launch the zero-config AMQP 1.0 broker with real-time TUI wire inspector
Type "amqp-in-rust serve --tui"
Enter
Sleep 4.5s

# 3. Inspect a TRANSFER frame payload (pretty JSON + AMQP sections)
Up
Sleep 1.2s
Up
Sleep 1.2s

# 4. Filter frames live by address
Type "/"
Sleep 400ms
Type "orders"
Enter
Sleep 1.8s
Type "/"
Escape
Sleep 800ms

# 5. Switch to View [2]: Connections & Links (Credit / Session Window Flow X-Ray)
Type "2"
Sleep 2.5s

# 6. Switch to View [3]: Queues, Topics & Dead-Letter Queues
Type "3"
Sleep 2.5s

# 7. Return to Live Frames and quit cleanly
Type "1"
Sleep 1s
Type "q"
Sleep 600ms
