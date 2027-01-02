# TigerTeam Support (iPhone and iPad)

TigerTeam shows you what your AI coding agents are doing and lets you answer them. It needs a **TigerTeam server, version 0.8.0 or later**, on your own computer. To look around without one, choose **Try Demo Workspace** on the first screen, or later in the app's server settings. The demo also works offline. Only web links in it need a connection, and they open outside TigerTeam.

## Get started

1. **Install the server** on **each** Mac, Windows or Linux machine where you run your AI shells: [download and instructions](https://github.com/thegreystone/tigerteam-mcp#readme). Machines on the same network discover each other automatically.
2. **Open the web console** on one of them, at `http://localhost:8089` (the default port, or the web console address printed at startup).
3. **Set up your passkey** in the console, under **Operator**, if you haven't yet.
4. Choose **Pair an iPhone…** in the console. This works for an iPad too. A QR code appears.
5. In the app, tap **Scan Pairing QR Code** and point the camera at it.
6. **Compare the six digits** on both screens. If they're the same, confirm on the computer with your passkey.

## If something doesn't work

**The app can't reach the server**
- Your device and the computer must be on the same network, or on the same VPN such as Tailscale. Guest Wi-Fi often keeps devices apart.
- Allow the local network: iOS **Settings → Privacy & Security → Local Network → TigerTeam**.
- The computer's firewall must allow incoming connections on TCP port `18089`.

**The camera doesn't start**
- Allow it in iOS **Settings → Apps → TigerTeam → Camera**, or paste the pairing code instead.

**The pairing code has expired**
- Choose **Pair an iPhone…** again. Each code works once and only for a short time.

**The six digits are different**
- Don't confirm. Cancel on both sides and start again. If it happens again, somebody may be interfering with the connection.

**I can read but not write**
- The server may have lost contact with most of your other machines. Check them in the web console.

**No notifications arrive**
- The app uses no push service. Notifications arrive only while the app is open or was used a moment ago.

**I lost my device**
- Open the web console, go to the devices under **Operator**, and revoke it. Once a server has received this, it rejects new requests from that device. Revoking doesn't erase the device. If you turned on Apple's **Find My** before you lost it, you can request a remote erase there.

## Get help

Search or open an issue at <https://github.com/thegreystone/tigerteam-mcp/issues>. Please include the app version, the server version and your iOS version. Issues are public: leave out tokens, pairing codes and private messages.

Report a security problem privately, with **Report a vulnerability** on the repository's **Security** page, if it's offered there. If not, open an issue that only asks for a private contact.

See also the [privacy policy](PRIVACY.md).
