import {
  AdditiveBlending, BufferGeometry, Float32BufferAttribute, Mesh, NormalBlending,
  PerspectiveCamera, PlaneGeometry, Points, Scene, ShaderMaterial, Vector2, WebGLRenderer,
} from "three";

// A closed tube whose centre line rises and falls through two opposite folds.
// Both the surface and the motes use the same time and viewing angle.
const surface = `
  uniform float time, energy;
  varying vec3 vPosition;
  varying vec3 vNormal;
  varying vec2 vParam;
  const float tau = 6.283185307;
  vec3 tube(vec2 a, out vec2 param) {
    float u = a.x;
    float v = a.y;
    float bend = 2.0 * u - 0.29 * time;
    float phase = 3.0 * u + 0.32 * time;
    float twist = v + u + 0.3 * sin(phase);
    float r = 0.91 + 0.09 * sin(phase);
    float wave = energy * (.03 + .046 * sin(5.*u - time * 4.7));
    float minor = 0.43 + 0.085 * cos(phase + 1.4) + 0.03 * sin(bend + v * 3.) + wave;
    float x = r + minor * cos(twist);
    param = vec2(u, twist);
    return vec3(x * cos(u), x * sin(u), 0.48 * sin(bend) + minor * sin(twist));
  }
  void main() {
    vec2 a = uv * tau;
    vec2 unused;
    vec3 p = tube(a, vParam);
    vec3 du = tube(a+vec2(.002,0.), unused)-p;
    vec3 dv = tube(a+vec2(0.,.002), unused)-p;
    vNormal = normalMatrix * normalize(cross(du,dv));
    vPosition = (modelViewMatrix * vec4(p, 1.)).xyz;
    gl_Position = projectionMatrix * vec4(vPosition, 1.);
  }
`;

const silk = `
  uniform float time;
  uniform float light, energy, focus;
  varying vec3 vPosition;
  varying vec3 vNormal;
  varying vec2 vParam;
  void main() {
    vec3 eye = normalize(-vPosition);
    vec3 normal = normalize(vNormal);
    float rim = 1. - clamp(dot(eye, normal), 0., 1.);
    vec3 r = reflect(-eye, normal);
    float u = vParam.x, v = vParam.y;
    float w = 0.5 + 0.5 * sin(2. * u + v + 0.45 * sin(3.*u + time * 0.42));
    vec3 sea = mix(vec3(0.027,0.093,0.25),vec3(.04,.52,.57),w);
    vec3 pearl = mix(vec3(.47,.43,1.),vec3(.39,1.,.91),w);
    pearl = mix(pearl, vec3(.83,.57,1.), .68*focus);
    float caustic = r.y + 0.24*r.x + .45*sin(r.z * 3.1 + time * .3);
    float band = exp(-6.0 * abs(caustic-.54)) + .8 * exp(-12.0 * abs(caustic+.64));
    float arc = pow(max(0.,dot(r,normalize(vec3(-.75,.6,.24)))),9.);
    float line = 62.*(v - u) + 7.*sin(2.*u+time*.3);
    float silk = (0.5+0.5*cos(line)) * (1.-smoothstep(.4,3.,fwidth(line)));
    float flare = pow(.5+.5*cos(.5*line+3.*time),12.) * .36 * (1.-smoothstep(1.,5.,fwidth(line)));
    float spec = pow(rim,2.3) + band*.93 + arc;
    vec3 color = mix(sea * .35, sea, clamp(.55+normal.y*.4+.18*r.z,0.,1.));
    color += pearl * (.13 + spec + silk*.16 + flare*band);
    color += energy * vec3(.03,.14,.12) * (.7 + silk);
    color += vec3(.9,.98,1.) * (.54*pow(rim,7.) + .56*pow(band,4.));
    color += vec3(.95,.53,.38) * smoothstep(.3,.96,r.x) * (1.-w) * (.4+band);
    color = mix(color, color*.87+vec3(.03,.04,.08),light);
    gl_FragColor = vec4(color,1.);
  }
`;

const scatter = `
  uniform float time, scale;
  varying float alpha;
  void main() {
    float t = position.x+time*(.035+.025*position.z);
    float r = position.y;
    vec3 p = vec3(cos(t)*r, .56*sin(t)*r + .09*cos(t*3.+time*.28), sin(t)*r*.78);
    p.y += (position.z-.5)*(.12+1.3*(r-1.42));
    p.y += p.x*.21;
    gl_Position = projectionMatrix * modelViewMatrix * vec4(p,1.);
    gl_PointSize = scale*(.75+2.8*pow(position.z,8.));
    alpha = (.42+.35*sin(position.x*82.+time))*max(.1,1.-(r-1.42)*.64);
  }
`;
const star = `
  varying float alpha;
  uniform float light;
  void main() {
    float d = distance(gl_PointCoord,vec2(.5));
    gl_FragColor=vec4(mix(vec3(.61,.95,1.),vec3(.07,.23,.53),light), alpha*(1.-smoothstep(.08,.5,d)));
  }
`;

export type FieldActivity = "quiet" | "listening" | "thinking" | "speaking" | "idle";

export function mountField(canvas: HTMLCanvasElement, compact: boolean, onFailure: () => void) {
  const gl = canvas.getContext("webgl2", { alpha: true, antialias: true, powerPreference: "low-power" });
  if (!gl) throw new Error("WebGL unavailable");
  const renderer = new WebGLRenderer({ canvas, context: gl, alpha: true, antialias: true });
  const camera = new PerspectiveCamera(36, 1, .1, 30);
  camera.position.z = 5.65;
  const scene = new Scene();
  const uniforms = {
    time: { value: 0 }, light: { value: 0 }, scale: { value: 1 },
    energy: { value: 0 }, focus: { value: 0 },
  };
  let activity: FieldActivity = "idle";
  const shape = new Mesh(
    new PlaneGeometry(1, 1, compact ? 124 : 216, compact ? 60 : 104),
    new ShaderMaterial({ uniforms, vertexShader: surface, fragmentShader: silk }),
  );
  // Stable distribution, even when a user navigates away and returns.
  let seed = 59;
  const random = () => (seed = (seed * 16807) % 2147483647) / 2147483647;
  const positions: number[] = [];
  for (let i=0; i < (compact ? 500 : 1800); i++) {
    positions.push(random()*Math.PI*2, 1.42+1.45*random()**2, random());
  }
  const dust = new Points(
    new BufferGeometry().setAttribute("position", new Float32BufferAttribute(positions, 3)),
    new ShaderMaterial({ uniforms, vertexShader: scatter, fragmentShader: star, transparent: true, depthWrite: false }),
  );
  scene.add(shape, dust);
  const target = new Vector2(), offset = new Vector2();
  let raf = 0, previous = 0, visible = false, paused = false, disposed = false;
  function draw(now: number) {
    raf = 0;
    if (disposed || !visible || document.hidden || gl!.isContextLost()) return;
    if (!paused) raf = requestAnimationFrame(draw);
    if (!paused && previous && now - previous < (compact ? 40 : 30)) return;
    if (!paused) {
      const energy = activity === "speaking" ? 1 : activity === "listening" ? .24 : 0;
      uniforms.energy.value += .14 * (energy - uniforms.energy.value);
      uniforms.focus.value += .12 * (Number(activity === "thinking") - uniforms.focus.value);
      const speed = activity === "quiet" ? .28 : 1 + uniforms.energy.value * .74 + uniforms.focus.value;
      if (previous) uniforms.time.value += speed * Math.min(.06, (now - previous) / 1000);
      offset.lerp(target,.075);
    }
    previous = now;
    const t = uniforms.time.value;
    shape.rotation.set(-.6 + .11*Math.sin(t*.29) + offset.y*.4, -.38 + offset.x*.52, .22 + .1*Math.sin(t*.25));
    dust.rotation.z = .04*Math.sin(t*.35) + offset.x*.12;
    renderer.render(scene,camera);
  }
  function refresh() {
    cancelAnimationFrame(raf);
    previous = 0;
    raf = requestAnimationFrame(draw);
  }
  function resize() {
    const w = canvas.clientWidth, h = canvas.clientHeight;
    if (!w || !h) return;
    const ratio = Math.min(window.devicePixelRatio, compact ? 1.5 : 2, 1400/Math.max(w,h));
    renderer.setSize(Math.round(w*ratio), Math.round(h*ratio), false);
    camera.aspect = w/h;
    camera.position.z = 5.65 / Math.min(1,camera.aspect);
    camera.updateProjectionMatrix();
    uniforms.scale.value = ratio * Math.min(1, h / 300);
    refresh();
  }
  function theme() {
    const light = document.documentElement.dataset.theme === "light";
    uniforms.light.value = Number(light);
    dust.material.blending = light ? NormalBlending : AdditiveBlending;
    refresh();
  }
  function move(event: PointerEvent) {
    if (paused) return;
    target.set(2*event.offsetX/canvas.clientWidth-1, 2*event.offsetY/canvas.clientHeight-1);
  }
  function leave() { target.set(0,0); }
  const size = new ResizeObserver(resize);
  const intersection = new IntersectionObserver(([entry]) => {
    visible = entry.isIntersecting;
    refresh();
  });
  size.observe(canvas);
  intersection.observe(canvas);
  canvas.addEventListener("pointermove", move);
  canvas.addEventListener("pointerleave", leave);
  canvas.addEventListener("webglcontextlost", onFailure);
  document.addEventListener("visibilitychange", refresh);
  window.addEventListener("lampos:theme-change", theme);
  theme();
  resize();
  return {
    setActivity(value: FieldActivity) { activity = value; },
    pause(value: boolean) { paused = value; refresh(); },
    dispose() {
      disposed = true;
      cancelAnimationFrame(raf);
      size.disconnect();
      intersection.disconnect();
      canvas.removeEventListener("pointermove", move);
      canvas.removeEventListener("pointerleave", leave);
      canvas.removeEventListener("webglcontextlost", onFailure);
      document.removeEventListener("visibilitychange", refresh);
      window.removeEventListener("lampos:theme-change", theme);
      for (const object of [shape,dust]) {
        object.geometry.dispose();
        object.material.dispose();
      }
      renderer.dispose();
    },
  };
}
