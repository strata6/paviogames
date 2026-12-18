PAVIO GAMES — WEB ARTWORK EDITION

START
Open index.html in a browser, or upload this entire folder to a static web host.
Use Arcade from the navigation to browse the complete collection.

WHAT CHANGED
- Game tiles use real cover artwork from the collection's web-hosted cover archive.
- JS13K games request their published screenshots lazily as tiles come into view.
- Tiles use consistent cover cropping and a title-derived fallback when a source image is missing or blocked.
- The artwork archive is cached by the browser after it loads, so later visits can start faster.

WHAT STAYS THE SAME
- Original game titles and game catalog data.
- Search, categories, alphabet/year filters, sorting, saved games and importing.
- Existing game download and launch behavior.
- Puckheads and Starfall pages and site navigation.

ARTWORK COVERAGE
The Arcade includes 354 CDN catalog games and 2,799 JS13K entries. The CDN titles are matched to the hosted cover archive; JS13K titles request their published screenshot. A source may not have artwork for every title, or a host may block a particular image, so unavailable artwork uses the fallback tile instead of a broken image.

NETWORK
Internet access is needed for web-hosted cover art, screenshots, and many hosted game files. The artwork archive is fetched from a CDN and cached by the browser. The package does not include copies of every game's remote image or playable game file.

FILES
- index.html: website homepage
- arcade.html: Arcade page
- arcade.js: Arcade catalog, artwork loading, filters, saves and launch logic
- script.js / styles.css: shared site behavior and visual styles
- originals.html, puckheads.html, starfall.html, about.html: other site pages
- source/fastixl-turbo-source.html: original uploaded collection file, retained for reference
