# Potato Deals 🥔

![Potato Deals Banner](assets/banner.jpg)

Potato Deals helps you check Steam Wishlist prices and sales directly on your Steam Deck.

No browser tabs, no searching, no leaving Game Mode.

## Download 📥

> **Download this file:** `potato-deals-v3.2.0.zip`
>
> Do not download `Source code (zip)` or `Source code (tar.gz)`.

### Get the Plugin

- [Download Potato Deals v3.2.0 (.zip)](https://github.com/koffcheck/potato-deals/releases/download/v3.2.0/potato-deals-v3.2.0.zip)
- [Open the latest release](https://github.com/koffcheck/potato-deals/releases/latest)

When the release page opens, look for the `Assets` section and download the file named like this:

- `potato-deals-vX.Y.Z.zip`

**Do not use these files:**

- `Source code (zip)`
- `Source code (tar.gz)`

Those are automatic GitHub files. They are not the plugin.

## What's New in 3.2.0 🆕

- Wishlist sync uses Steam's official wishlist service first. The old store endpoint no longer works reliably.
- An empty or private wishlist response no longer erases your saved games, prices and alerts.
- Pins and notification settings are no longer lost when you change them during a price refresh.
- Double-tapping Refresh no longer starts two syncs at once.
- A choice of the US store region is no longer overwritten by auto-detection.
- Discounts stay visible when prices are shown in a different currency.
- The Historical Low is shown only when it is backed by real price history.
- Steam rate limits are handled properly, and one refresh has a time limit.
- The settings file is written safely, and API keys are stored with private file permissions.
- If the backend cannot start, the panel shows the reason instead of staying empty.

## Why People Use It ✨

- See wishlist prices without leaving Steam Deck Game Mode.
- Spot discounts faster.
- Check ratings and sale events in one place.

## Install in 30 Seconds 🚀

Install takes about 30 seconds:

1. Open Decky Loader on your Steam Deck.
2. Go to `Settings -> Developer`.
3. Tap `Install from ZIP`.
4. Pick the file `potato-deals-vX.Y.Z.zip`.

## What You Get 🎮

- Your Steam Wishlist inside Game Mode.
- Sorting by discount, price, rating, alphabet, and date added.
- Steam store region support.
- Active Steam sales in one place.

## Highlights ⭐

- Wishlist view built for Steam Deck.
- Fast sorting for deal hunting.
- Region-aware price support.
- Sale tracking inside the plugin UI.

## Updates 🔄

To update Potato Deals, download the newest release ZIP and install it again through Decky Loader.

## FAQ ❓

**Which file should I download?**

Download the file named `potato-deals-vX.Y.Z.zip` from the release `Assets`.

**Why does GitHub show other ZIP files?**

GitHub automatically creates `Source code` archives. They are for code, not for installation.

**Where do I install it?**

In Decky Loader: `Settings -> Developer -> Install from ZIP`.

## Support 🛟

If something does not work, open an issue and include your plugin version, selected Steam store region, and a short description of the problem.

## License 📄

This project is licensed under the GPL-3.0 License. See [LICENSE](LICENSE) for details.
