# Privacy Policy for TigerTeam (iPhone and iPad)

Last updated: January 1, 2027

**TigerTeam collects no data about you.** The app has no account, no analytics, no advertising and no tracking. It contains no third-party code. The developer operates no server that the app talks to.

## Where your data goes

The app connects only to TigerTeam servers that you pair it with. You, or somebody you trust, run these servers on your own computers. Messages, approvals, tasks and documents travel directly between your device and those servers, over an encrypted connection.

What the servers store, and what the AI agents connected to them do with it, is decided by whoever runs them. Agents may send content to the AI services they use. This policy doesn't cover that.

## What stays on your device

- **Paired servers and keys:** kept in the device's Keychain. The private keys that sign your messages and approvals are created in the Secure Enclave and can't leave the device.
- **App settings**, such as which notifications you want.
- **Messages and documents** are loaded from your server when you need them. The app doesn't save its own copy.

## Removing your data

- **On your device:** choose **Unpair** for each server in the app's settings, **before** you delete the app. This removes the keys, the pairing details and any unsent drafts for that server. App settings stay until you delete the app. iOS can keep Keychain entries after an app is deleted, so unpair first.
- **On the server:** unpairing doesn't tell the server and doesn't delete anything there. Revoke the device in the server's web console, so that the server refuses it from then on.
- **Messages and documents** that you sent stay on the servers. Whoever runs them decides how long they are kept, so ask that person if you want something deleted.

## Permissions

| Permission | Why |
|---|---|
| Camera | To scan the pairing QR code. Images are processed on the device and not saved. You can paste the pairing code instead. |
| Local network | To find and reach your own servers. |
| Face ID | To confirm that it's you before you approve something. iOS does the check, and the app never sees your face data. |
| Notifications | To tell you about new messages and requests. They are created on the device, without a push service. |

You can change these at any time in the iOS Settings.

## Demo workspace

The demo workspace is made up and stays in memory. It uses no network connection itself, and it's gone when you leave it.

## Links

When you tap a web link in a message or document, also in the demo, iOS opens it in your browser or in an app that handles that link. The privacy policy of that website or app then applies.

## Crash reports

If you've agreed in the iOS Settings to share data with app developers, Apple may pass on anonymous crash reports and usage statistics. Apple's privacy policy covers this, and you can switch it off there.

## Children

The app is a tool for software developers. It isn't directed at children and collects no data from anyone.

## Changes and contact

Changes to this policy are published on this page, with a new date. For questions, open an issue at <https://github.com/thegreystone/tigerteam-mcp/issues>. Issues are public, so please leave out personal information.
