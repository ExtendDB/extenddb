### the console's styles come from a stylesheet, and its policy refuses inline styles

**What changed** (#1311). The console pages no longer carry `style` attributes or a `<style>` element. The styles are classes in a new file, `/console/assets/console.css`, which the server sends without a login, like the two script files. The Content-Security-Policy of the console pages now has `style-src 'self'` where 1.1.0 had `style-src 'self' 'unsafe-inline'`. The other directives are unchanged. The pages look the same.

**Who is affected.** An operator whose reverse proxy or firewall lets only the two script files through under `/console/assets/` must also let `console.css` through, or the pages show without styles. A browser tab that was open before the upgrade keeps the old page until it reloads. No catalog migration or configuration change is required.
