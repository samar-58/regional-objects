# Regional Objects

A durable cloud computer for AI agents.

## Beacon Blue

Calm and technical. The dashboard belongs in cloud infrastructure and data.
Use Linear as a reference for density, spacing and hierarchy. Use flat surfaces,
thin separators and one blue primary action per task. Avoid gradients.

| Seed | Light OKLCH | Light | Dark OKLCH | Dark |
| --- | --- | --- | --- | --- |
| background | 0.98 0.008 259 | `#f5f9fe` | 0.14 0.016 259 | `#060910` |
| card | 1 0 0 | `#ffffff` | 0.19 0.021 259 | `#0e141d` |
| primary | 0.465 0.17 256 | `#0056af` | 0.71 0.182 256 | `#5da3ff` |
| primary-soft | 0.65 0.142 256 | `#5190e4` | 0.82 0.137 256 | `#9dc7ff` |
| foreground | 0.19 0.016 259 | `#0f141b` | 0.97 0.01 259 | `#f1f5fc` |

## Type and controls

Use Manrope for headings (700), controls (650) and body text (500).
Use JetBrains Mono for commands, paths, output and exit codes. Serve both Latin
variable fonts locally with their OFL licenses. Use system fallbacks for other scripts.
Keep form inputs at 16px and touch targets at least 44px tall.
Make keyboard focus visible and pair status colors with text.

## Voice

Lead with the task. Use short verbs such as “Open workspace” and “Run command”.

Name the affected file, directory or command when possible. Preserve exact paths,
capitalization and exit codes.

Explain what happened and give a safe next step. When a command’s status is
uncertain, tell the user to check history before running it again.

## Color tokens

The personal dashboard uses these tokens in [dashboard.css](crates/server/src/dashboard/dashboard.css)
and follows the system color scheme. Text contrast is 17.5:1 in light mode and 18.2:1 in dark mode.
Primary button labels have 7.1:1 and 8.0:1 contrast respectively.

```css
:root {
  --background: oklch(0.98 0.008 259);
  --foreground: oklch(0.19 0.016 259);
  --card: oklch(1 0 0);
  --card-foreground: oklch(0.19 0.016 259);
  --popover: oklch(1 0 0);
  --popover-foreground: oklch(0.19 0.016 259);
  --primary: oklch(0.465 0.17 256);
  --primary-foreground: oklch(1 0 0);
  --primary-soft: oklch(0.65 0.142 256);
  --secondary: oklch(0.94 0 0);
  --secondary-foreground: oklch(0.19 0.016 259);
  --muted: oklch(0.95 0.008 259);
  --muted-foreground: oklch(0.45 0.016 259);
  --accent: oklch(0.92 0 0);
  --accent-foreground: oklch(0.19 0.016 259);
  --destructive: oklch(0.51 0.19 25);
  --destructive-foreground: oklch(1 0 0);
  --border: oklch(0.82 0.008 259);
  --input: oklch(0.98 0 0);
  --ring: oklch(0.465 0.17 256);
}

@media (prefers-color-scheme: dark) {
  :root {
    --background: oklch(0.14 0.016 259);
    --foreground: oklch(0.97 0.01 259);
    --card: oklch(0.19 0.021 259);
    --card-foreground: oklch(0.97 0.01 259);
    --popover: oklch(0.21 0.021 259);
    --popover-foreground: oklch(0.97 0.01 259);
    --primary: oklch(0.71 0.182 256);
    --primary-foreground: oklch(0.1 0 0);
    --primary-soft: oklch(0.82 0.137 256);
    --secondary: oklch(0.25 0.021 259);
    --secondary-foreground: oklch(0.97 0.01 259);
    --muted: oklch(0.22 0.016 259);
    --muted-foreground: oklch(0.73 0.01 259);
    --accent: oklch(0.27 0.021 259);
    --accent-foreground: oklch(0.97 0.01 259);
    --destructive: oklch(0.51 0.19 25);
    --destructive-foreground: oklch(1 0 0);
    --border: oklch(0.36 0.016 259);
    --input: oklch(0.24 0.021 259);
    --ring: oklch(0.71 0.182 256);
  }
}
```
