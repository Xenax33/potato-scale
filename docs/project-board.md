# Project board

**Board:** https://github.com/users/Xenax33/projects/1

The public roadmap is a GitHub Project (board view). Every experiment is an issue, and every issue is a card.

## Columns (the board's Status field)

| Status | Meaning |
| --- | --- |
| 💡 Ideas | Suggestions, mine or other people's (issues labelled `idea`) |
| 📐 Designed | Question, hypothesis and variants written down |
| 🔧 Building | Apps, scripts and data generator in progress |
| 🧪 Running | Load tests happening |
| ✍️ Writing up | Results in, README and post being written |
| ✅ Published | README done, post links added |

## One-time setup (after Git and the GitHub CLI are installed)

```powershell
gh auth login
gh auth refresh -s project            # the CLI needs the 'project' scope to manage boards
gh project create --owner "@me" --title "potato-scale lab"
gh label create experiment --color 8B5A2B --description "Planned experiment"
gh label create idea --color FBCA04 --description "Suggested experiment"
```

Then, on github.com:
1. Open the project → **Settings → Visibility → Public**, so anyone can see what's lined up.
2. Edit the **Status** field to the six columns above, and switch the view to **Board**.
3. Repo → **Projects** tab → link the project, so new issues can be added to it.
4. Project → **Workflows** → turn on *Auto-add to project* for this repo, so every new issue lands in 💡 Ideas.

Link the board from the top of the main README.
