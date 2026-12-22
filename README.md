<div align="center">

<img src="assets/banner.jpg" alt="Potato Deals" width="100%">

# 🥔 Potato Deals

### Your Steam wishlist prices, right in Game Mode

<b>English</b> · <a href="README.ru.md">Русский</a>

[![Release](https://img.shields.io/github/v/release/koffcheck/potato-deals?style=for-the-badge&color=66c0f4&labelColor=1b2838)](https://github.com/koffcheck/potato-deals/releases/latest)
[![Downloads](https://img.shields.io/github/downloads/koffcheck/potato-deals/total?style=for-the-badge&color=beee11&labelColor=1b2838)](https://github.com/koffcheck/potato-deals/releases)
[![Decky Loader](https://img.shields.io/badge/Decky-Loader-66c0f4?style=for-the-badge&labelColor=1b2838)](https://decky.xyz/)
[![License](https://img.shields.io/badge/License-GPL--3.0-94a3b8?style=for-the-badge&labelColor=1b2838)](LICENSE)

**[⬇️ Download v3.3.0](https://github.com/koffcheck/potato-deals/releases/download/v3.3.0/potato-deals-v3.3.0.zip)** · [Install](#install) · [Features](#features) · [Help](#help)

<table>
<tr>
<td width="25%"><img src="assets/screenshots/en-wishlist.png" alt="Your wishlist"></td>
<td width="25%"><img src="assets/screenshots/en-cards.png" alt="Deck rating and price status"></td>
<td width="25%"><img src="assets/screenshots/en-sales.png" alt="Steam sales"></td>
<td width="25%"><img src="assets/screenshots/en-settings.png" alt="Regions and currencies"></td>
</tr>
<tr>
<td align="center"><sub><b>Your wishlist</b></sub></td>
<td align="center"><sub><b>Deck rating and price status</b></sub></td>
<td align="center"><sub><b>Steam sales</b></sub></td>
<td align="center"><sub><b>Regions and currencies</b></sub></td>
</tr>
</table>

</div>

Potato Deals is a [Decky Loader](https://decky.xyz/) plugin for Steam Deck. Press `···`, open the panel and see which games from your wishlist are on sale. No browser, no store, no leaving your game.

<a id="features"></a>

## ✨ Features

| Feature | What you get |
|---|---|
| 💸 **All prices at a glance** | Current price, standard price and discount for every game on your wishlist. |
| ⚡ **Quick refresh** | One request covers up to 100 games. Prices older than 30 minutes refresh when you open the panel. |
| 🎮 **Steam Deck rating** | Verified, Playable or Unsupported, right on the card. |
| 🔎 **No mystery dashes** | No price? The card says why: free, not released, not in your region or not for sale. |
| 🏆 **Metacritic and release dates** | Decide what is worth buying without opening the store. |
| 🎉 **Steam sales** | Current and upcoming events with dates and progress. |
| 🌍 **12 regions, 10 currencies** | Prices come from your region's store and are converted to the currency you choose. |
| 🗂️ **Sort your way** | By discount, price, title, wishlist order or Metacritic. Your choice is remembered. |
| 📴 **Works offline** | The saved list opens right away, even without internet. |

Tap any game to open its Steam page. The interface is available in English, Русский and 简体中文.

<a id="install"></a>

## 🚀 Install in a minute

You need [Decky Loader](https://decky.xyz/) on your Steam Deck.

1. Download **[potato-deals-v3.3.0.zip](https://github.com/koffcheck/potato-deals/releases/download/v3.3.0/potato-deals-v3.3.0.zip)** to your Deck.
2. In Game Mode press `···` → **Decky** → **Settings** (gear icon) → **Developer**.
3. Choose **Install from ZIP** and select the file.

Updating works the same way: install the new ZIP over the old one. Your settings and prices are kept.

> [!IMPORTANT]
> Take the file named `potato-deals-vX.Y.Z.zip`. GitHub adds `Source code` archives automatically: they are not the plugin and cannot be installed.

## 🎮 First start

1. Open the **Settings** tab (gear). The plugin tries to find your Steam ID itself. If the field is empty, enter your 17-digit SteamID64 from [steamid.io](https://steamid.io/).
2. Pick your **region**, **currency** and **language**.
3. Go to the **Wishlist** tab and press **Refresh List**.

> [!NOTE]
> Your wishlist must be public: Steam → Profile → Edit Profile → Privacy Settings → **Game details: Public**.

<a id="help"></a>

## 🛟 If something is wrong

| Problem | What to do |
|---|---|
| "List is empty or private" | Make your game details public (see above) and press **Refresh List** again. |
| A card shows a dash instead of a price | The price has not loaded yet. Refresh the list. |
| No prices right after changing region | Wait a few seconds for the refresh to finish. |
| "Rate limit" message | Steam is limiting requests. Wait a few minutes and try again. |
| "Plugin backend failed to start" | Reinstall the latest ZIP. If that does not help, open an issue with the message shown. |

Found a bug or have an idea? [Open an issue](https://github.com/koffcheck/potato-deals/issues) and include the plugin version (bottom of the Settings tab) and your region. English and Russian are both fine.

## 🔒 Privacy

Your data stays on your Steam Deck. No account login, API key or root access is needed. The plugin only contacts Steam, the [exchange rate service](https://www.exchangerate-api.com/) and CheapShark (for Metacritic scores).

## 🆕 What's new in 3.3.0

- Refreshing prices takes a few seconds instead of about a minute.
- Cards show Steam Deck compatibility and the reason when there is no price.
- Prices refresh by themselves when you open the panel, and the sort order is remembered.
- Game titles follow the plugin language, and new games have covers again.
- A temporary file read error can no longer erase your list and prices.
- Prices appear in your chosen currency right away, without updating exchange rates by hand.
- Changing the region while a refresh is running is no longer ignored.
- Pre-orders are no longer marked as released.

<details>
<summary>3.2.1</summary>

- Prices are now loaded in batches. Large wishlists and region changes (for example to Uzbekistan) no longer leave most games without a price.
- Pinned games stay pinned after you switch the store region.

</details>

<details>
<summary>3.2.0</summary>

- Wishlist sync uses Steam's official wishlist service. The old store endpoint no longer works reliably.
- An empty or private wishlist response no longer erases your saved games and prices.
- Pressing Refresh twice no longer starts two syncs at once.
- A choice of the US region is no longer overwritten by auto-detection.
- Discount badges stay visible when prices are shown in another currency.
- The data file is written safely and is readable only by you.
- If the backend can't start, the panel shows the reason instead of staying empty.

</details>

<details>
<summary><b>🛠️ Build from source</b></summary>

Requirements: Node.js 20+, Python 3.9+, `zip`.

```bash
npm ci
npm run typecheck
npm test
npm run build
npm run package   # builds release/potato-deals-vX.Y.Z.zip
```

The frontend is in `src/index.tsx` (React, `@decky/ui`). The Python backend is in `main.py` and `backend/`.

</details>

## 📄 License

GPL-3.0, see [LICENSE](LICENSE). Not affiliated with Valve or Steam.
