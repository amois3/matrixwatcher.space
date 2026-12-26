// The pages to read: only the cat in the headline and the face in the logo need a script.
import {calm, pet, logo} from './scenes.js';
import './analytics.js';

const canvas = document.getElementById('pet'), cat = pet(canvas, canvas.dataset.pose), face = logo(document.querySelector('.brand svg'));
let seen = true, before = 0;
new IntersectionObserver(([entry]) => { seen = entry.isIntersecting; }).observe(canvas);
addEventListener('resize', cat.fit); cat.fit();
if (calm) addEventListener('pointermove', () => { cat.draw(0); face.draw(0); }, {passive: true});
else requestAnimationFrame(function loop(t) { const dt = Math.min(.05, (t - before) / 1000); before = t; if (!document.hidden) { face.draw(dt); if (seen) cat.draw(dt); } requestAnimationFrame(loop); });
