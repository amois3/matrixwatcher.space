// The pages to read: only the cat in the headline needs a script.
import {calm, pet} from './scenes.js';
import './analytics.js';

const canvas = document.getElementById('pet'), cat = pet(canvas, canvas.dataset.pose);
let seen = true, before = 0;
new IntersectionObserver(([entry]) => { seen = entry.isIntersecting; }).observe(canvas);
addEventListener('resize', cat.fit); cat.fit();
if (calm) addEventListener('pointermove', () => cat.draw(0), {passive: true});
else requestAnimationFrame(function loop(t) { const dt = Math.min(.05, (t - before) / 1000); before = t; if (seen && !document.hidden) cat.draw(dt); requestAnimationFrame(loop); });
