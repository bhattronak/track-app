/**
 * VANGUARD // Multi-Camera Spatial Intelligence & MOT Pipeline Controller
 * Powers 4 concurrent optical/synthetic streams, corner-bracket targeting HUDs,
 * rolling telemetry sparklines, and live GCP / Redis / SQLite / BigQuery / Dataflow controls.
 */

const TRACKABLE_CLASSES = [
  { id: 'person', label: 'Person', color: '#10b981', defaultOn: true },
  { id: 'cell phone', label: 'Phone', color: '#e4e4e7', defaultOn: true },
  { id: 'car', label: 'Vehicle', color: '#38bdf8', defaultOn: true },
  { id: 'laptop', label: 'Laptop', color: '#a3e635', defaultOn: true },
  { id: 'backpack', label: 'Pack', color: '#2dd4bf', defaultOn: true },
  { id: 'bottle', label: 'Bottle', color: '#f472b6', defaultOn: true },
  { id: 'cup', label: 'Vessel', color: '#fbbf24', defaultOn: true },
  { id: 'book', label: 'Parcel', color: '#fb923c', defaultOn: false },
];

const ALGO_SPECS = {
  bytetrack:
    'Two-stage Kalman IoU association retaining low-score occluded detections (<code>[τ_low, τ_high)</code>). Zero Re-ID CNN latency.',
  deepsort:
    'Cascaded motion gate fused with 24-D spatial appearance cosine similarity indexed into the live Vector DB.',
  sort:
    'Single-stage linear Kalman filter + Hungarian/Greedy IoU on <code>D_high</code> only. Minimal CPU overhead; drops IDs under occlusion.',
};

const RETICLE_PALETTE = [
  '#10b981', '#e4e4e7', '#38bdf8', '#a3e635', '#2dd4bf', '#cbd5e1', '#6ee7b7', '#93c5fd',
];

function colorForTrackId(id) {
  return RETICLE_PALETTE[(id - 1) % RETICLE_PALETTE.length];
}

/**
 * Industrial Optical Feed & Spatial Floorplan Renderer
 * Produces realistic desaturated CCTV surveillance geometry, lane markings,
 * fiducial crosshairs, physical occluders, and optical timecode HUD.
 */
class PlantCameraScene {
  constructor(camConfig, width, height) {
    this.camConfig = camConfig;
    this.width = width;
    this.height = height;
    this.frameCounter = Math.floor(Math.random() * 9000) + 1000;
    this.reset();
  }

  reset() {
    this.time = 0;
    const preset = this.camConfig.scenePreset;

    if (preset === 'gate') {
      this.lanes = [
        { x: 0, y: 238, w: 640, h: 86, label: 'VEHICULAR INGRESS LANE 01' },
        { x: 0, y: 92, w: 640, h: 118, label: 'PEDESTRIAN CORRIDOR NORTH' },
      ];
      this.occluders = [
        { x: 262, y: 68, w: 94, h: 245, code: 'STRUCT-G1', label: 'SECURITY GANTRY' },
      ];
      this.entities = [
        { gtId: 101, class: 'person', x: 52, y: 112, w: 38, h: 78, vx: 1.75, vy: 0.14, baseConf: 0.93, embedding: [0.95, 0.1, 0.1, 0.8, 0.2, 0.0, 0.1, 0.9] },
        { gtId: 102, class: 'person', x: 545, y: 124, w: 38, h: 76, vx: -1.65, vy: -0.12, baseConf: 0.91, embedding: [0.1, 0.92, 0.15, 0.1, 0.85, 0.2, 0.8, 0.1] },
        { gtId: 103, class: 'cell phone', x: 84, y: 140, w: 18, h: 26, vx: 1.75, vy: 0.14, baseConf: 0.86, hostIdx: 0, embedding: [0.2, 0.1, 0.95, 0.3, 0.1, 0.9, 0.4, 0.2] },
        { gtId: 104, class: 'car', x: 38, y: 254, w: 104, h: 52, vx: 2.45, vy: 0, baseConf: 0.96, embedding: [0.5, 0.5, 0.8, 0.9, 0.1, 0.1, 0.2, 0.7] },
      ];
    } else if (preset === 'assembly') {
      this.lanes = [
        { x: 0, y: 100, w: 640, h: 165, label: 'AUTOMATED CELL // LINE-B' },
      ];
      this.occluders = [
        { x: 182, y: 78, w: 82, h: 205, code: 'CELL-ARM-1', label: 'GANTRY OCCLUDER' },
        { x: 416, y: 88, w: 76, h: 190, code: 'SHIELD-B2', label: 'OPTICAL PARTITION' },
      ];
      this.entities = [
        { gtId: 201, class: 'person', x: 46, y: 116, w: 38, h: 78, vx: 1.55, vy: 0.22, baseConf: 0.92, embedding: [0.88, 0.2, 0.2, 0.7, 0.1, 0.2, 0.3, 0.85] },
        { gtId: 202, class: 'person', x: 540, y: 138, w: 38, h: 78, vx: -1.62, vy: -0.2, baseConf: 0.90, embedding: [0.2, 0.85, 0.3, 0.2, 0.9, 0.1, 0.75, 0.2] },
        { gtId: 203, class: 'laptop', x: 310, y: 120, w: 42, h: 30, vx: -1.15, vy: 0.38, baseConf: 0.87, embedding: [0.1, 0.8, 0.7, 0.2, 0.9, 0.4, 0.1, 0.3] },
        { gtId: 204, class: 'bottle', x: 475, y: 235, w: 20, h: 38, vx: -1.35, vy: -0.28, baseConf: 0.84, embedding: [0.9, 0.2, 0.8, 0.1, 0.3, 0.7, 0.2, 0.4] },
      ];
    } else if (preset === 'dock') {
      this.lanes = [
        { x: 0, y: 205, w: 640, h: 105, label: 'FREIGHT BAY 04 // APRON' },
      ];
      this.occluders = [
        { x: 274, y: 64, w: 106, h: 225, code: 'RACK-D04', label: 'PALLET BULKHEAD' },
      ];
      this.entities = [
        { gtId: 301, class: 'car', x: 32, y: 226, w: 112, h: 58, vx: 2.2, vy: 0.05, baseConf: 0.95, embedding: [0.6, 0.4, 0.8, 0.85, 0.2, 0.1, 0.2, 0.8] },
        { gtId: 302, class: 'person', x: 512, y: 108, w: 38, h: 78, vx: -1.8, vy: 0.18, baseConf: 0.91, embedding: [0.92, 0.15, 0.1, 0.75, 0.25, 0.05, 0.15, 0.88] },
        { gtId: 303, class: 'backpack', x: 534, y: 132, w: 28, h: 38, vx: -1.8, vy: 0.18, baseConf: 0.85, hostIdx: 1, embedding: [0.1, 0.75, 0.85, 0.3, 0.2, 0.8, 0.4, 0.3] },
        { gtId: 304, class: 'cell phone', x: 115, y: 105, w: 18, h: 26, vx: 1.45, vy: 0.32, baseConf: 0.83, embedding: [0.25, 0.1, 0.92, 0.35, 0.1, 0.88, 0.35, 0.25] },
      ];
    } else {
      this.lanes = [
        { x: 0, y: 95, w: 640, h: 190, label: 'METROLOGY & QC STATION' },
      ];
      this.occluders = [
        { x: 268, y: 78, w: 88, h: 198, code: 'OPT-SHIELD', label: 'CALIBRATION RIG' },
      ];
      this.entities = [
        { gtId: 401, class: 'person', x: 74, y: 112, w: 40, h: 80, vx: 1.65, vy: 0.16, baseConf: 0.93, embedding: [0.91, 0.12, 0.12, 0.82, 0.18, 0.05, 0.12, 0.91] },
        { gtId: 402, class: 'cell phone', x: 470, y: 158, w: 20, h: 30, vx: -1.55, vy: -0.18, baseConf: 0.88, embedding: [0.22, 0.12, 0.94, 0.28, 0.12, 0.91, 0.38, 0.22] },
        { gtId: 403, class: 'cup', x: 192, y: 222, w: 24, h: 30, vx: 1.25, vy: -0.25, baseConf: 0.85, embedding: [0.85, 0.65, 0.1, 0.2, 0.7, 0.3, 0.1, 0.5] },
      ];
    }
  }

  triggerCrossing() {
    if (this.entities.length >= 2) {
      this.entities[0].x = 128;
      this.entities[0].y = 136;
      this.entities[0].vx = 2.15;
      this.entities[0].vy = 0.08;
      this.entities[1].x = 472;
      this.entities[1].y = 140;
      this.entities[1].vx = -2.15;
      this.entities[1].vy = -0.08;
    }
  }

  stepAndRender(ctx, stepScale = 1) {
    this.time += stepScale;
    this.frameCounter += 1;
    const W = this.width;
    const H = this.height;

    // 1. Industrial desaturated concrete/sensor base
    ctx.fillStyle = '#0a0b0e';
    ctx.fillRect(0, 0, W, H);

    // Architectural zones / lanes
    for (const lane of this.lanes) {
      ctx.fillStyle = '#0f1116';
      ctx.fillRect(lane.x, lane.y, lane.w, lane.h);
      ctx.strokeStyle = 'rgba(255, 255, 255, 0.06)';
      ctx.setLineDash([8, 6]);
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(lane.x, lane.y);
      ctx.lineTo(lane.x + lane.w, lane.y);
      ctx.moveTo(lane.x, lane.y + lane.h);
      ctx.lineTo(lane.x + lane.w, lane.y + lane.h);
      ctx.stroke();
      ctx.setLineDash([]);

      ctx.fillStyle = 'rgba(255, 255, 255, 0.13)';
      ctx.font = '500 8.5px "JetBrains Mono", monospace';
      ctx.fillText(lane.label, 12, lane.y + 13);
    }

    // Precision 64px calibration grid + fiducial crosshairs
    ctx.strokeStyle = 'rgba(255, 255, 255, 0.025)';
    ctx.lineWidth = 1;
    for (let x = 64; x < W; x += 64) {
      ctx.beginPath();
      ctx.moveTo(x, 0);
      ctx.lineTo(x, H);
      ctx.stroke();
    }
    for (let y = 64; y < H; y += 64) {
      ctx.beginPath();
      ctx.moveTo(0, y);
      ctx.lineTo(W, y);
      ctx.stroke();
    }

    // Center optical fiducial '+'
    ctx.strokeStyle = 'rgba(255, 255, 255, 0.12)';
    ctx.beginPath();
    ctx.moveTo(W / 2 - 8, H / 2);
    ctx.lineTo(W / 2 + 8, H / 2);
    ctx.moveTo(W / 2, H / 2 - 8);
    ctx.lineTo(W / 2, H / 2 + 8);
    ctx.stroke();

    const detections = [];

    // 2. Advance & Render Spatial Entities (Realistic physical silhouettes)
    for (let idx = 0; idx < this.entities.length; idx++) {
      const ent = this.entities[idx];
      if (typeof ent.hostIdx === 'number') {
        const host = this.entities[ent.hostIdx];
        ent.x = host.x + host.w - 8 + Math.sin(this.time * 0.09) * 3;
        ent.y = host.y + 28;
      } else {
        ent.x += ent.vx * stepScale;
        ent.y += ent.vy * stepScale;

        if (ent.x < 16) { ent.x = 16; ent.vx = Math.abs(ent.vx); }
        else if (ent.x + ent.w > W - 16) { ent.x = W - 16 - ent.w; ent.vx = -Math.abs(ent.vx); }
        if (ent.y < 34) { ent.y = 34; ent.vy = Math.abs(ent.vy); }
        else if (ent.y + ent.h > H - 28) { ent.y = H - 28 - ent.h; ent.vy = -Math.abs(ent.vy); }
      }

      this.drawPhysicalSilhouette(ctx, ent);

      // Compute occlusion attenuation
      let maxOcc = 0;
      for (const occ of this.occluders) {
        const ix1 = Math.max(ent.x, occ.x);
        const iy1 = Math.max(ent.y, occ.y);
        const ix2 = Math.min(ent.x + ent.w, occ.x + occ.w);
        const iy2 = Math.min(ent.y + ent.h, occ.y + occ.h);
        const area = Math.max(0, ix2 - ix1) * Math.max(0, iy2 - iy1);
        maxOcc = Math.max(maxOcc, area / (ent.w * ent.h));
      }

      const jitter = Math.sin(this.time * 0.15 + ent.gtId) * 0.022;
      const score = Math.max(0.17, Math.min(0.98, ent.baseConf - maxOcc * 0.69 + jitter));

      detections.push({
        bbox: [ent.x, ent.y, ent.w, ent.h],
        score,
        class: ent.class,
        gtId: ent.gtId,
        embedding: ent.embedding,
      });
    }

    // 3. Render Physical Occluder Structures (Hatched architectural bulkhead)
    for (const occ of this.occluders) {
      ctx.save();
      ctx.fillStyle = 'rgba(12, 13, 17, 0.86)';
      ctx.fillRect(occ.x, occ.y, occ.w, occ.h);

      // Diagonal technical hatching inside occluder
      ctx.beginPath();
      ctx.rect(occ.x, occ.y, occ.w, occ.h);
      ctx.clip();
      ctx.strokeStyle = 'rgba(255, 255, 255, 0.045)';
      ctx.lineWidth = 1;
      for (let d = -occ.h; d < occ.w + occ.h; d += 12) {
        ctx.moveTo(occ.x + d, occ.y);
        ctx.lineTo(occ.x + d - occ.h, occ.y + occ.h);
      }
      ctx.stroke();
      ctx.restore();

      ctx.save();
      ctx.strokeStyle = 'rgba(245, 158, 11, 0.42)';
      ctx.lineWidth = 1;
      ctx.strokeRect(occ.x + 0.5, occ.y + 0.5, occ.w - 1, occ.h - 1);

      ctx.fillStyle = 'rgba(245, 158, 11, 0.82)';
      ctx.font = '600 8.5px "JetBrains Mono", monospace';
      ctx.fillText(occ.code, occ.x + 6, occ.y + 13);
      ctx.fillStyle = 'rgba(161, 161, 170, 0.65)';
      ctx.font = '400 8px "JetBrains Mono", monospace';
      ctx.fillText('OCCLUSION ZONE', occ.x + 6, occ.y + 23);
      ctx.restore();
    }

    // 4. Bottom Camera OSD Telemetry Strip
    const nowIso = new Date().toISOString().slice(11, 22);
    ctx.fillStyle = 'rgba(7, 7, 9, 0.72)';
    ctx.fillRect(0, H - 20, W, 20);
    ctx.fillStyle = 'rgba(161, 161, 170, 0.72)';
    ctx.font = '400 9px "JetBrains Mono", monospace';
    ctx.fillText(`TC ${nowIso}  FRM:${this.frameCounter}  RES:640x360`, 8, H - 7);
    ctx.fillText(`GAIN:+2.4dB  VPN:SYNC`, W - 138, H - 7);

    return detections;
  }

  drawPhysicalSilhouette(ctx, ent) {
    ctx.save();
    const cx = ent.x + ent.w / 2;
    const cy = ent.y + ent.h / 2;

    if (ent.class === 'car') {
      // Industrial AGV / Vehicle chassis silhouette
      ctx.fillStyle = '#242731';
      ctx.strokeStyle = '#525866';
      ctx.lineWidth = 1.2;
      ctx.beginPath();
      ctx.roundRect(ent.x, ent.y, ent.w, ent.h, 5);
      ctx.fill();
      ctx.stroke();

      // Cabin / windshield geometry
      ctx.fillStyle = '#15171e';
      ctx.fillRect(ent.x + ent.w * 0.22, ent.y + 6, ent.w * 0.54, ent.h - 12);

      // Headlamp subtle cones
      const dir = ent.vx >= 0 ? 1 : -1;
      const hx = dir > 0 ? ent.x + ent.w : ent.x;
      ctx.fillStyle = 'rgba(244, 244, 246, 0.12)';
      ctx.beginPath();
      ctx.moveTo(hx, ent.y + 6);
      ctx.lineTo(hx + dir * 28, ent.y - 4);
      ctx.lineTo(hx + dir * 28, ent.y + ent.h + 4);
      ctx.lineTo(hx, ent.y + ent.h - 6);
      ctx.closePath();
      ctx.fill();
    } else if (ent.class === 'person') {
      // Articulated human silhouette (torso + head)
      ctx.fillStyle = 'rgba(212, 212, 216, 0.16)';
      ctx.strokeStyle = 'rgba(212, 212, 216, 0.42)';
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.roundRect(ent.x + 5, ent.y + 18, ent.w - 10, ent.h - 20, 6);
      ctx.fill();
      ctx.stroke();

      // Head
      ctx.fillStyle = 'rgba(244, 244, 246, 0.35)';
      ctx.beginPath();
      ctx.arc(cx, ent.y + 10, 7, 0, Math.PI * 2);
      ctx.fill();
    } else {
      // Compact asset silhouette (phone, laptop, pack, vessel)
      ctx.fillStyle = 'rgba(161, 161, 170, 0.18)';
      ctx.strokeStyle = 'rgba(212, 212, 216, 0.45)';
      ctx.lineWidth = 1;
      ctx.fillRect(ent.x, ent.y, ent.w, ent.h);
      ctx.strokeRect(ent.x, ent.y, ent.w, ent.h);
      ctx.fillStyle = 'rgba(244, 244, 246, 0.25)';
      ctx.beginPath();
      ctx.arc(cx, cy, 2, 0, Math.PI * 2);
      ctx.fill();
    }
    ctx.restore();
  }
}

class MultiCameraAdminApp {
  constructor() {
    this.viewMode = 'grid'; // 'grid' | 'single' | 'architecture' | 'benchmarks'
    this.selectedCamId = 'cam-04';
    this.inspectedNodeKey = 'edge_sqlite';
    this.lastArchPayload = null;
    this.syncInFlight = false;

    this.isPlaying = true;
    this.detectorModel = null;
    this.webcamStream = null;

    this.config = {
      algorithm: 'bytetrack',
      highThresh: 0.50,
      lowThresh: 0.15,
      iouThresh: 0.25,
      maxAge: 30,
      targetFps: 20,
      showTrails: true,
      showLowBoxes: true,
      showKalman: false,
      backendSync: true,
    };

    this.selectedClasses = new Set(
      TRACKABLE_CLASSES.filter((c) => c.defaultOn).map((c) => c.id)
    );

    this.cameras = [
      { id: 'cam-01', code: 'CAM-01', name: 'CAM-01 // NORTH-GATE', zone: 'North Gate', ip: '10.42.1.101', scenePreset: 'gate' },
      { id: 'cam-02', code: 'CAM-02', name: 'CAM-02 // ASSEMBLY-LINE-B', zone: 'Assembly B', ip: '10.42.1.102', scenePreset: 'assembly' },
      { id: 'cam-03', code: 'CAM-03', name: 'CAM-03 // LOGISTICS-BAY-04', zone: 'Bay 04', ip: '10.42.1.103', scenePreset: 'dock' },
      { id: 'cam-04', code: 'CAM-04', name: 'CAM-04 // OPTICAL-QC-BENCH', zone: 'Optical QC', ip: '10.42.1.104', scenePreset: 'qc' },
    ].map((cfg) => {
      const canvas = document.getElementById(`canvas-${cfg.id}`);
      const ctx = canvas.getContext('2d', { willReadFrequently: true });
      const videoEl = document.createElement('video');
      videoEl.playsInline = true;
      videoEl.muted = true;
      videoEl.loop = true;
      return {
        ...cfg,
        canvas,
        ctx,
        videoEl,
        mediaMode: 'sim', // 'sim' | 'webcam' | 'upload'
        tracker: new MultiObjectTracker(),
        scene: new PlantCameraScene(cfg, canvas.width, canvas.height),
        lastTracks: [],
      };
    });

    this.singleCanvas = document.getElementById('singleFocusCanvas');
    this.singleCtx = this.singleCanvas.getContext('2d');
    this.sparkCanvas = document.getElementById('telemetrySparkline');
    this.sparkCtx = this.sparkCanvas.getContext('2d');
    this.sparkHistory = new Array(60).fill(0);
    this.sparkLowHistory = new Array(60).fill(0);

    this.lastProcessedTime = performance.now();
    this.lastBackendSyncTime = 0;
    this.lastSparkSampleTime = 0;
    this.fpsSmooth = 20;
    this.redisWritesDisplay = 0;

    this.initUI();
    this.startUtcClock();
    this.loadDetector();
    this.refreshArchitectureStatus();
    setInterval(() => this.refreshArchitectureStatus(), 3500);
    requestAnimationFrame(() => this.loop());
  }

  toast(msg, isWarn = false) {
    const stack = document.getElementById('toastStack');
    if (!stack) return;
    const el = document.createElement('div');
    el.className = `sys-toast ${isWarn ? 'toast-warn' : ''}`;
    el.textContent = msg;
    stack.appendChild(el);
    setTimeout(() => {
      el.remove();
    }, 3400);
  }

  startUtcClock() {
    const el = document.getElementById('sysClockUtc');
    const tick = () => {
      el.textContent = new Date().toISOString().slice(11, 19) + ' UTC';
    };
    tick();
    setInterval(tick, 1000);
  }

  initUI() {
    // Left Stream Navigation + Single Quick Switcher
    const navEl = document.getElementById('cameraNavList');
    const quickSwitchEl = document.getElementById('singleQuickSwitch');
    this.renderCamNav = () => {
      navEl.innerHTML = this.cameras
        .map(
          (c) => `
          <div class="stream-item ${this.selectedCamId === c.id ? 'active' : ''}" data-select-cam="${c.id}">
            <div class="stream-item-left">
              <span class="rec-dot"></span>
              <span class="stream-code">${c.code}</span>
              <span class="stream-zone">${c.zone}</span>
            </div>
            <span class="stream-count" id="nav-stat-${c.id}">0</span>
          </div>
        `
        )
        .join('');

      navEl.querySelectorAll('.stream-item').forEach((el) => {
        el.addEventListener('click', () => this.openSingleCamera(el.dataset.selectCam));
      });

      if (quickSwitchEl) {
        quickSwitchEl.innerHTML = this.cameras
          .map(
            (c) =>
              `<button type="button" class="qcam-btn ${this.selectedCamId === c.id ? 'active' : ''}" data-qcam="${c.id}">${c.code}</button>`
          )
          .join('');
        quickSwitchEl.querySelectorAll('.qcam-btn').forEach((btn) => {
          btn.addEventListener('click', () => this.openSingleCamera(btn.dataset.qcam));
        });
      }
    };
    this.renderCamNav();

    // Matrix feed cell clicks
    document.querySelectorAll('.feed-cell').forEach((tile) => {
      tile.addEventListener('click', () => this.openSingleCamera(tile.dataset.camId));
    });

    // Top Segmented Switcher
    document.getElementById('btnViewGrid').addEventListener('click', () => this.setViewMode('grid'));
    document.getElementById('btnViewSingle').addEventListener('click', () => this.setViewMode('single'));
    document.getElementById('btnViewArchitecture').addEventListener('click', () => {
      this.setViewMode('architecture');
      this.refreshArchitectureStatus();
    });
    document.getElementById('btnViewBenchmarks').addEventListener('click', () => this.setViewMode('benchmarks'));
    document.getElementById('btnBackToGrid').addEventListener('click', () => this.setViewMode('grid'));

    // Association Engine Tabs
    const algoTabs = document.querySelectorAll('.algo-tab');
    algoTabs.forEach((tab) => {
      tab.addEventListener('click', () => {
        algoTabs.forEach((t) => t.classList.remove('active'));
        tab.classList.add('active');
        const algo = tab.dataset.tracker;
        this.config.algorithm = algo;
        document.getElementById('activeTrackerBadge').textContent = algo.toUpperCase();
        document.getElementById('algoMicroSpec').innerHTML = ALGO_SPECS[algo];
        document.getElementById('lowThreshGroup').classList.toggle('disabled', algo !== 'bytetrack');
        this.updateFooterMeta();
      });
    });

    // Taxonomy Filter
    const taxContainer = document.getElementById('classChipsContainer');
    const renderTaxonomy = () => {
      taxContainer.innerHTML = '';
      for (const cls of TRACKABLE_CLASSES) {
        const btn = document.createElement('button');
        btn.type = 'button';
        btn.className = `tax-item ${this.selectedClasses.has(cls.id) ? 'active' : ''}`;
        btn.innerHTML = `
          <span class="tax-left">
            <span class="tax-swatch" style="background:${cls.color}"></span>
            <span>${cls.label}</span>
          </span>
        `;
        btn.addEventListener('click', () => {
          if (this.selectedClasses.has(cls.id)) this.selectedClasses.delete(cls.id);
          else this.selectedClasses.add(cls.id);
          renderTaxonomy();
        });
        taxContainer.appendChild(btn);
      }
    };
    renderTaxonomy();

    document.getElementById('btnSelectAllClasses').addEventListener('click', () => {
      TRACKABLE_CLASSES.forEach((c) => this.selectedClasses.add(c.id));
      renderTaxonomy();
    });
    document.getElementById('btnSelectCoreClasses').addEventListener('click', () => {
      this.selectedClasses.clear();
      this.selectedClasses.add('person');
      this.selectedClasses.add('cell phone');
      renderTaxonomy();
    });
    document.getElementById('btnClearClasses').addEventListener('click', () => {
      this.selectedClasses.clear();
      renderTaxonomy();
    });

    // Precision Sliders
    const bindSlider = (id, valId, key, fmt) => {
      const el = document.getElementById(id);
      const out = document.getElementById(valId);
      el.addEventListener('input', () => {
        const val = key === 'maxAge' ? parseInt(el.value, 10) : parseFloat(el.value);
        this.config[key] = val;
        out.textContent = fmt(val);
        this.updateFooterMeta();
      });
    };
    bindSlider('sliderHighThresh', 'valHighThresh', 'highThresh', (v) => v.toFixed(2));
    bindSlider('sliderLowThresh', 'valLowThresh', 'lowThresh', (v) => v.toFixed(2));
    bindSlider('sliderIouThresh', 'valIouThresh', 'iouThresh', (v) => v.toFixed(2));
    bindSlider('sliderMaxAge', 'valMaxAge', 'maxAge', (v) => `${v}f`);

    // Sampling FPS Slider & Steps
    const fpsSlider = document.getElementById('sliderTargetFps');
    const fpsValEl = document.getElementById('valTargetFps');
    const fpsSteps = document.querySelectorAll('.fps-step');
    const setFps = (fps) => {
      this.config.targetFps = fps;
      fpsSlider.value = String(fps);
      fpsValEl.textContent = `${fps} Hz`;
      fpsSteps.forEach((b) => b.classList.toggle('active', parseInt(b.dataset.fps, 10) === fps));
      fetch('/api/rtsp/fps', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ target_fps: fps }),
      }).catch(() => {});
    };
    fpsSlider.addEventListener('input', () => setFps(parseInt(fpsSlider.value, 10)));
    fpsSteps.forEach((b) => b.addEventListener('click', () => setFps(parseInt(b.dataset.fps, 10))));

    // Reset Defaults
    document.getElementById('btnResetDefaults').addEventListener('click', () => {
      this.config.highThresh = 0.50;
      this.config.lowThresh = 0.15;
      this.config.iouThresh = 0.25;
      this.config.maxAge = 30;
      document.getElementById('sliderHighThresh').value = '0.50';
      document.getElementById('valHighThresh').textContent = '0.50';
      document.getElementById('sliderLowThresh').value = '0.15';
      document.getElementById('valLowThresh').textContent = '0.15';
      document.getElementById('sliderIouThresh').value = '0.25';
      document.getElementById('valIouThresh').textContent = '0.25';
      document.getElementById('sliderMaxAge').value = '30';
      document.getElementById('valMaxAge').textContent = '30f';
      setFps(20);
      this.updateFooterMeta();
    });

    // Toggles
    document.getElementById('chkShowTrails').addEventListener('change', (e) => (this.config.showTrails = e.target.checked));
    document.getElementById('chkShowLowBoxes').addEventListener('change', (e) => (this.config.showLowBoxes = e.target.checked));
    document.getElementById('chkShowKalman').addEventListener('change', (e) => (this.config.showKalman = e.target.checked));
    document.getElementById('chkBackendSync').addEventListener('change', (e) => (this.config.backendSync = e.target.checked));

    // Per-Camera RTSP Modal, Webcam, MP4 Video & Synthetic Reset
    const rtspModal = document.getElementById('rtspModal');
    document.getElementById('btnOpenRtspModal').addEventListener('click', () => {
      rtspModal.style.display = 'flex';
    });
    document.getElementById('btnCloseRtspModal').addEventListener('click', () => {
      rtspModal.style.display = 'none';
    });
    document.querySelectorAll('.btn-rtsp-bind').forEach((btn) => {
      btn.addEventListener('click', () => {
        const cid = btn.dataset.rtspCam;
        const url = document.getElementById(`rtsp-url-${cid}`).value.trim();
        if (!url) {
          this.toast(`Enter an RTSP or HTTP stream URL for ${cid.toUpperCase()}`, true);
          return;
        }
        this.connectRtspStream(cid, url);
      });
    });
    document.querySelectorAll('.btn-rtsp-drop').forEach((btn) => {
      btn.addEventListener('click', () => this.resetCameraSource(btn.dataset.dropCam));
    });
    document.getElementById('btnConnectAllRtsp').addEventListener('click', async () => {
      let connectedAny = false;
      for (const cam of this.cameras) {
        const url = document.getElementById(`rtsp-url-${cam.id}`).value.trim();
        if (url) {
          connectedAny = true;
          await this.connectRtspStream(cam.id, url);
        }
      }
      if (!connectedAny) this.toast('Enter at least one RTSP stream URL above', true);
      else rtspModal.style.display = 'none';
    });

    document.getElementById('btnEnableWebcam').addEventListener('click', () => {
      this.bindWebcamToCamera(this.selectedCamId || 'cam-04');
    });
    document.getElementById('btnUploadVideo').addEventListener('click', () => {
      document.getElementById('videoFileInput').click();
    });
    document.getElementById('btnResetStreamSource').addEventListener('click', () => {
      this.resetCameraSource(this.selectedCamId || 'cam-04');
    });
    document.getElementById('videoFileInput').addEventListener('change', (e) => {
      const file = e.target.files[0];
      if (!file) return;
      const targetId = this.selectedCamId || 'cam-04';
      const cam = this.cameras.find((c) => c.id === targetId) || this.cameras[3];
      if (cam.mediaMode === 'webcam') this.stopWebcam();
      cam.videoEl.srcObject = null;
      cam.videoEl.src = URL.createObjectURL(file);
      cam.videoEl.play();
      cam.mediaMode = 'upload';
      cam.tracker.reset();
      const tagEl = document.getElementById(`src-tag-${cam.id}`);
      if (tagEl) tagEl.textContent = `MP4: ${file.name.slice(0, 12).toUpperCase()}`;
      this.toast(`Loaded ${file.name} onto ${cam.code}`);
      this.openSingleCamera(cam.id);
      e.target.value = '';
    });

    // Stage Bar Controls
    document.getElementById('btnTogglePlayAll').addEventListener('click', (e) => {
      this.isPlaying = !this.isPlaying;
      e.target.textContent = this.isPlaying ? 'PAUSE' : 'RESUME';
      this.cameras.forEach((c) => {
        if (c.mediaMode === 'upload') {
          if (this.isPlaying) c.videoEl.play();
          else c.videoEl.pause();
        }
      });
    });
    document.getElementById('btnResetAllTrackers').addEventListener('click', () => {
      this.cameras.forEach((c) => c.tracker.reset());
      this.toast('Purged and reset all camera Track IDs');
    });
    document.getElementById('btnTriggerAllCrossings').addEventListener('click', () => {
      this.cameras.forEach((c) => c.scene.triggerCrossing());
      this.toast('Injected crowd/occlusion crossing event across synthetic streams');
    });
    document.getElementById('btnSnapshotToGcs').addEventListener('click', () => {
      const target = this.viewMode === 'single' ? this.selectedCamId : 'cam-01';
      this.uploadSnapshotToGCS(target);
    });

    // Topology DAG Node Click Inspector
    document.querySelectorAll('.topo-node').forEach((node) => {
      node.addEventListener('click', () => {
        document.querySelectorAll('.topo-node').forEach((n) => n.classList.remove('active-node'));
        node.classList.add('active-node');
        this.inspectedNodeKey = node.dataset.node;
        this.renderInspectedNodeJson();
      });
    });

    // Cloud Pipeline Execution Buttons
    document.getElementById('btnArchUploadSample').addEventListener('click', () => this.uploadSnapshotToGCS('cam-01'));
    document.getElementById('btnFlushBigQuery').addEventListener('click', () => this.flushBigQuery());
    document.getElementById('btnArchFlushBq').addEventListener('click', () => this.flushBigQuery());
    document.getElementById('btnQuickFlushBq').addEventListener('click', () => this.flushBigQuery());
    document.getElementById('btnRefreshArch').addEventListener('click', () => this.refreshArchitectureStatus());
    document.getElementById('btnRunDataflow').addEventListener('click', () => this.runDataflowPipeline());
    document.getElementById('btnRunMlflow').addEventListener('click', () => this.runMlflowPipeline());

    this.updateFooterMeta();
  }

  updateFooterMeta() {
    const el = document.getElementById('matrixFooterMeta');
    if (el) {
      el.textContent = `ENGINE: ${this.config.algorithm.toUpperCase()} · GATE: ${this.config.highThresh.toFixed(2)} / ${this.config.lowThresh.toFixed(2)} · IOU: ${this.config.iouThresh.toFixed(2)}`;
    }
  }

  setViewMode(mode) {
    this.viewMode = mode;
    document.querySelectorAll('.seg-btn').forEach((b) => b.classList.toggle('active', b.dataset.view === mode));

    document.getElementById('viewGridContainer').style.display = mode === 'grid' ? 'flex' : 'none';
    document.getElementById('viewSingleContainer').style.display = mode === 'single' ? 'flex' : 'none';
    document.getElementById('viewArchContainer').style.display = mode === 'architecture' ? 'block' : 'none';
    document.getElementById('viewBenchContainer').style.display = mode === 'benchmarks' ? 'block' : 'none';

    document.getElementById('btnBackToGrid').style.display = mode === 'single' ? 'inline-block' : 'none';

    const ctxTitle = document.getElementById('stageContextTitle');
    if (mode === 'grid') {
      ctxTitle.textContent = 'MULTI-STREAM MATRIX // 4 ACTIVE FEEDS';
    } else if (mode === 'single') {
      const cam = this.cameras.find((c) => c.id === this.selectedCamId);
      ctxTitle.textContent = cam ? `${cam.name} // ${cam.ip}` : 'SINGLE FEED';
    } else if (mode === 'architecture') {
      ctxTitle.textContent = 'CLOUD TOPOLOGY & TELEMETRY DAG // TRACK-APP-516315';
    } else {
      ctxTitle.textContent = 'TRACKING ARCHITECTURE BENCHMARK SPECIFICATION';
    }

    document.getElementById('telemetryScopeTitle').textContent =
      mode === 'single' ? `${this.selectedCamId.toUpperCase()} TELEMETRY` : 'CLUSTER TELEMETRY';
    this.renderCamNav();
  }

  openSingleCamera(camId) {
    this.selectedCamId = camId;
    this.setViewMode('single');
  }

  async bindWebcamToCamera(camId) {
    const cam = this.cameras.find((c) => c.id === camId) || this.cameras[3];
    try {
      this.stopWebcam();
      const stream = await navigator.mediaDevices.getUserMedia({
        video: { width: { ideal: 1280 }, height: { ideal: 720 }, facingMode: 'user' },
        audio: false,
      });
      this.webcamStream = stream;
      this.cameras.forEach((c) => {
        if (c.mediaMode === 'webcam') {
          c.mediaMode = 'sim';
          c.videoEl.srcObject = null;
          const oldTag = document.getElementById(`src-tag-${c.id}`);
          if (oldTag) oldTag.textContent = c.ip;
        }
      });
      cam.videoEl.src = '';
      cam.videoEl.srcObject = stream;
      await cam.videoEl.play();
      cam.mediaMode = 'webcam';
      cam.tracker.reset();
      const tagEl = document.getElementById(`src-tag-${cam.id}`);
      if (tagEl) tagEl.textContent = 'WEBCAM LIVE';
      this.toast(`Live webcam bound to ${cam.code}`);
      this.openSingleCamera(cam.id);
    } catch (err) {
      this.toast(`Camera access denied/unavailable: ${err.message}`, true);
      this.logConsole(`[CAMERA ERR] ${err.message}`);
    }
  }

  async connectRtspStream(camId, streamUrl) {
    const cam = this.cameras.find((c) => c.id === camId);
    if (!cam) return;
    const stateEl = document.getElementById(`rtsp-state-${camId}`);
    if (stateEl) stateEl.textContent = 'INIT...';
    this.toast(`Connecting ${cam.code} -> ${streamUrl} ...`);
    try {
      const res = await fetch('/api/rtsp/connect', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          camera_id: camId,
          stream_url: streamUrl,
          target_fps: this.config.targetFps,
        }),
      });
      const data = await res.json();
      if (!data.ok) {
        if (stateEl) { stateEl.textContent = 'ERR'; stateEl.classList.remove('live'); }
        this.toast(`${cam.code} RTSP failed: ${data.stream.last_error || 'Unreachable'}`, true);
        return;
      }
      if (cam.mediaMode === 'webcam') this.stopWebcam();
      cam.mediaMode = 'rtsp';
      cam.rtspBitmap = null;
      cam.rtspFetchBusy = false;
      cam.tracker.reset();
      if (stateEl) { stateEl.textContent = 'LIVE'; stateEl.classList.add('live'); }
      const tagEl = document.getElementById(`src-tag-${camId}`);
      if (tagEl) tagEl.textContent = 'RTSP LIVE';
      this.toast(`${cam.code} streaming RTSP (${data.stream.status})`);
    } catch (err) {
      if (stateEl) stateEl.textContent = 'ERR';
      this.toast(`RTSP connect error: ${err.message}`, true);
    }
  }

  pollRtspFrame(cam) {
    if (cam.rtspFetchBusy) return;
    cam.rtspFetchBusy = true;
    fetch(`/api/rtsp/frame/${cam.id}.jpg?t=${Date.now()}`, { cache: 'no-store' })
      .then((r) => (r.status === 200 ? r.blob() : null))
      .then((blob) => (blob ? createImageBitmap(blob) : null))
      .then((bmp) => {
        if (bmp) {
          if (cam.rtspBitmap && cam.rtspBitmap.close) cam.rtspBitmap.close();
          cam.rtspBitmap = bmp;
        }
      })
      .catch(() => {})
      .finally(() => {
        cam.rtspFetchBusy = false;
      });
  }

  resetCameraSource(camId) {
    const cam = this.cameras.find((c) => c.id === camId) || this.cameras[3];
    if (cam.mediaMode === 'webcam') this.stopWebcam();
    if (cam.mediaMode === 'rtsp') {
      fetch(`/api/rtsp/disconnect/${cam.id}`, { method: 'POST' }).catch(() => {});
    }
    cam.videoEl.pause();
    cam.videoEl.srcObject = null;
    cam.videoEl.src = '';
    cam.mediaMode = 'sim';
    cam.rtspBitmap = null;
    cam.tracker.reset();
    const stateEl = document.getElementById(`rtsp-state-${cam.id}`);
    if (stateEl) { stateEl.textContent = 'SYNTH'; stateEl.classList.remove('live'); }
    const tagEl = document.getElementById(`src-tag-${cam.id}`);
    if (tagEl) tagEl.textContent = cam.id === 'cam-04' ? 'SYNTHETIC' : cam.ip;
    this.toast(`Restored synthetic stream on ${cam.code}`);
  }

  stopWebcam() {
    if (this.webcamStream) {
      this.webcamStream.getTracks().forEach((t) => t.stop());
      this.webcamStream = null;
    }
  }

  async loadDetector() {
    const led = document.getElementById('detectorLed');
    const txt = document.getElementById('statusText');
    try {
      if (window.cocoSsd) {
        this.detectorModel = await window.cocoSsd.load({ base: 'lite_mobilenet_v2' });
        led.className = 'led led-emerald';
        txt.textContent = 'COCO-SSD: READY';
      } else {
        txt.textContent = 'DETECTOR: SYNTH';
      }
    } catch (err) {
      txt.textContent = 'DETECTOR: SYNTH';
    }
  }

  async loop() {
    const now = performance.now();
    const minInterval = 1000 / Math.max(1, this.config.targetFps);
    const elapsed = now - this.lastProcessedTime;

    if (this.isPlaying && elapsed >= minInterval) {
      this.lastProcessedTime = now;
      this.fpsSmooth = 0.82 * this.fpsSmooth + 0.18 * (1000 / Math.max(1, elapsed));
      const stepScale = Math.min(6, Math.max(0.5, elapsed / (1000 / 24)));

      for (const cam of this.cameras) {
        let rawDetections = [];
        if (cam.mediaMode === 'rtsp') {
          this.pollRtspFrame(cam);
          if (cam.rtspBitmap) {
            cam.ctx.drawImage(cam.rtspBitmap, 0, 0, cam.canvas.width, cam.canvas.height);
            if (this.detectorModel) {
              const preds = await this.detectorModel.detect(cam.canvas, 24, 0.08);
              rawDetections = preds.map((p) => ({
                bbox: p.bbox,
                score: p.score,
                class: p.class,
                embedding:
                  this.config.algorithm === 'deepsort'
                    ? extractAppearanceEmbedding(cam.ctx, p.bbox, cam.canvas.width, cam.canvas.height)
                    : null,
              }));
            }
          }
        } else if (cam.mediaMode !== 'sim' && cam.videoEl.readyState >= 2) {
          cam.ctx.drawImage(cam.videoEl, 0, 0, cam.canvas.width, cam.canvas.height);
          if (this.detectorModel) {
            const preds = await this.detectorModel.detect(cam.canvas, 24, 0.08);
            rawDetections = preds.map((p) => ({
              bbox: p.bbox,
              score: p.score,
              class: p.class,
              embedding:
                this.config.algorithm === 'deepsort'
                  ? extractAppearanceEmbedding(cam.ctx, p.bbox, cam.canvas.width, cam.canvas.height)
                  : null,
            }));
          }
        } else {
          rawDetections = cam.scene.stepAndRender(cam.ctx, stepScale);
        }

        const filtered = rawDetections.filter((d) => this.selectedClasses.has(d.class));
        const activeTracks = cam.tracker.step(filtered, this.config);
        cam.lastTracks = activeTracks;

        this.renderTacticalReticles(cam.ctx, activeTracks);

        const visibleCount = activeTracks.filter((t) => t.timeSinceUpdate === 0).length;
        const statEl = document.getElementById(`stat-${cam.id}`);
        if (statEl) statEl.textContent = `${visibleCount} TRK`;
        const navStatEl = document.getElementById(`nav-stat-${cam.id}`);
        if (navStatEl) navStatEl.textContent = String(visibleCount);
      }

      if (this.viewMode === 'single') {
        const focused = this.cameras.find((c) => c.id === this.selectedCamId);
        if (focused) {
          this.singleCtx.imageSmoothingEnabled = true;
          this.singleCtx.drawImage(focused.canvas, 0, 0, this.singleCanvas.width, this.singleCanvas.height);
        }
      }

      this.updateTelemetryUI(now);

      if (this.config.backendSync && now - this.lastBackendSyncTime >= 1200) {
        this.lastBackendSyncTime = now;
        this.syncCamerasToBackend();
      }
    }

    requestAnimationFrame(() => this.loop());
  }

  /**
   * Precision Corner-Bracket Targeting HUD + Kinematic Vectors
   */
  renderTacticalReticles(ctx, tracks) {
    for (const trk of tracks) {
      const isCoasting = trk.timeSinceUpdate > 0;
      if (isCoasting && !this.config.showKalman) continue;
      if (trk.matchStage === 'low' && !this.config.showLowBoxes) continue;

      const isLow = trk.matchStage === 'low';
      const primaryColor = isCoasting
        ? '#71717a'
        : isLow
        ? '#f59e0b'
        : colorForTrackId(trk.id);

      const [x, y, w, h] = trk.bbox;
      const cx = x + w / 2;
      const cy = y + h / 2;

      // 1. Kinematic Trajectory Vector Trail
      if (this.config.showTrails && trk.history.length > 1) {
        ctx.save();
        ctx.beginPath();
        trk.history.forEach(([hx, hy], idx) => (idx === 0 ? ctx.moveTo(hx, hy) : ctx.lineTo(hx, hy)));
        ctx.strokeStyle = primaryColor;
        ctx.lineWidth = 1.25;
        ctx.globalAlpha = 0.5;
        ctx.stroke();

        // Center-of-mass node
        ctx.fillStyle = primaryColor;
        ctx.globalAlpha = 0.9;
        ctx.fillRect(cx - 1.5, cy - 1.5, 3, 3);
        ctx.restore();
      }

      // 2. Subtle Bounding Frame + Sharp Corner Targeting Brackets
      ctx.save();
      ctx.strokeStyle = primaryColor;
      ctx.globalAlpha = isCoasting ? 0.35 : 0.25;
      ctx.lineWidth = 1;
      if (isLow || isCoasting) ctx.setLineDash([4, 3]);
      ctx.strokeRect(x, y, w, h);
      ctx.setLineDash([]);

      // Corner Brackets
      ctx.globalAlpha = 0.95;
      ctx.lineWidth = 1.8;
      const arm = Math.min(9, Math.max(4, Math.min(w, h) * 0.24));
      ctx.beginPath();
      // Top-left
      ctx.moveTo(x, y + arm); ctx.lineTo(x, y); ctx.lineTo(x + arm, y);
      // Top-right
      ctx.moveTo(x + w - arm, y); ctx.lineTo(x + w, y); ctx.lineTo(x + w, y + arm);
      // Bottom-right
      ctx.moveTo(x + w, y + h - arm); ctx.lineTo(x + w, y + h); ctx.lineTo(x + w - arm, y + h);
      // Bottom-left
      ctx.moveTo(x + arm, y + h); ctx.lineTo(x, y + h); ctx.lineTo(x, y + h - arm);
      ctx.stroke();

      // 3. Compact Technical Micro-Tag
      const idStr = String(trk.id).padStart(3, '0');
      const stageFlag = isLow ? ' LOW' : trk.matchStage === 'reid' ? ' REID' : isCoasting ? ' CST' : '';
      const label = `${idStr} ${trk.className.toUpperCase()} ${(trk.score * 100).toFixed(0)}%${stageFlag}`;

      ctx.font = '600 9px "JetBrains Mono", monospace';
      const tw = ctx.measureText(label).width;
      const tagH = 13;
      const tagY = Math.max(18, y - tagH - 2);

      ctx.fillStyle = 'rgba(9, 9, 11, 0.88)';
      ctx.fillRect(x, tagY, tw + 8, tagH);
      ctx.fillStyle = primaryColor;
      ctx.fillRect(x, tagY, 2, tagH); // Left accent bar

      ctx.fillStyle = isLow ? '#fbbf24' : '#f4f4f6';
      ctx.fillText(label, x + 5, tagY + 9.5);
      ctx.restore();
    }
  }

  updateTelemetryUI(now) {
    const scopeCams =
      this.viewMode === 'single'
        ? this.cameras.filter((c) => c.id === this.selectedCamId)
        : this.cameras;

    let activeCount = 0;
    let totalIds = 0;
    let lowRescues = 0;
    const allTracks = [];

    for (const c of scopeCams) {
      totalIds += c.tracker.nextId - 1;
      lowRescues += c.tracker.lowStageRescues;
      for (const t of c.lastTracks) {
        if (t.timeSinceUpdate === 0) activeCount += 1;
        allTracks.push({ camId: c.code, ...t });
      }
    }

    document.getElementById('metricFps').textContent = `${this.fpsSmooth.toFixed(1)} HZ`;
    document.getElementById('metricActiveTracks').textContent = String(activeCount);
    document.getElementById('metricTotalIds').textContent = String(totalIds);
    document.getElementById('metricLowRescues').textContent = String(lowRescues);
    document.getElementById('metricRedisWrites').textContent = String(this.redisWritesDisplay);
    document.getElementById('activeCountPill').textContent = `${activeCount} LIVE`;

    // Sample sparkline every 450ms
    if (now - this.lastSparkSampleTime >= 450) {
      this.lastSparkSampleTime = now;
      this.sparkHistory.push(activeCount);
      this.sparkHistory.shift();
      const lowActive = allTracks.filter((t) => t.matchStage === 'low').length;
      this.sparkLowHistory.push(lowActive);
      this.sparkLowHistory.shift();
      this.drawSparkline();
    }

    const listEl = document.getElementById('activeTrackList');
    if (allTracks.length === 0) {
      listEl.innerHTML = `<div class="empty-ledger">NO ENTITIES IN GATE</div>`;
      return;
    }

    listEl.innerHTML = allTracks
      .slice(0, 18)
      .map((t) => {
        const idStr = `#${String(t.id).padStart(3, '0')}`;
        const stg =
          t.timeSinceUpdate > 0
            ? 'KALMAN'
            : t.matchStage === 'low'
            ? 'D_LOW'
            : t.matchStage === 'reid'
            ? 'RE-ID'
            : 'D_HIGH';
        return `
          <div class="entity-row">
            <span class="ent-id">${idStr}</span>
            <span class="ent-cls">${t.className} <small>${t.camId}</small></span>
            <span class="ent-stage ${t.matchStage === 'low' ? 'stage-low' : ''}">${stg}</span>
            <span class="ent-conf">${(t.score * 100).toFixed(0)}%</span>
          </div>
        `;
      })
      .join('');
  }

  drawSparkline() {
    const ctx = this.sparkCtx;
    const W = this.sparkCanvas.width;
    const H = this.sparkCanvas.height;
    ctx.clearRect(0, 0, W, H);

    const peak = Math.max(6, ...this.sparkHistory);
    document.getElementById('sparkPeakLabel').textContent = `PEAK: ${Math.max(...this.sparkHistory)}`;

    // Subtle baseline grid
    ctx.strokeStyle = 'rgba(255, 255, 255, 0.05)';
    ctx.lineWidth = 1;
    ctx.beginPath();
    ctx.moveTo(0, H / 2);
    ctx.lineTo(W, H / 2);
    ctx.stroke();

    // Primary Track Density Area + Line
    ctx.beginPath();
    this.sparkHistory.forEach((v, i) => {
      const x = (i / (this.sparkHistory.length - 1)) * W;
      const y = H - 4 - (v / peak) * (H - 10);
      if (i === 0) ctx.moveTo(x, y);
      else ctx.lineTo(x, y);
    });
    ctx.strokeStyle = '#10b981';
    ctx.lineWidth = 1.4;
    ctx.stroke();

    ctx.lineTo(W, H);
    ctx.lineTo(0, H);
    ctx.closePath();
    ctx.fillStyle = 'rgba(16, 185, 129, 0.10)';
    ctx.fill();
  }

  async syncCamerasToBackend() {
    if (this.syncInFlight) return;
    this.syncInFlight = true;
    try {
      const frames = this.cameras.map((cam) => {
        const visibleTracks = cam.lastTracks.filter((t) => t.timeSinceUpdate === 0);
        return {
          camera_id: cam.id,
          plant_zone: cam.zone,
          algorithm: this.config.algorithm,
          fps: this.fpsSmooth,
          target_fps: this.config.targetFps,
          low_rescues: cam.tracker.lowStageRescues,
          id_switches: cam.tracker.idSwitches,
          tracks: visibleTracks.map((t) => ({
            id: t.id,
            className: t.className,
            score: t.score,
            bbox: t.bbox,
            matchStage: t.matchStage,
            embedding: t.embedding || null,
          })),
          upload_to_gcs: false,
        };
      });

      await fetch('/api/ingest/batch', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ frames }),
      });
    } catch (e) {
      // Offline safe
    } finally {
      this.syncInFlight = false;
    }
  }

  async uploadSnapshotToGCS(camId) {
    const cam = this.cameras.find((c) => c.id === camId) || this.cameras[0];
    const imageB64 = cam.canvas.toDataURL('image/jpeg', 0.78);
    const visibleTracks = cam.lastTracks.filter((t) => t.timeSinceUpdate === 0);
    this.logConsole(`[INGEST] Uploading frame from ${cam.code} -> SQLite + gs://track-app-516315-plant-frames ...`);
    try {
      const res = await fetch('/api/ingest/frame', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          camera_id: cam.id,
          plant_zone: cam.zone,
          algorithm: this.config.algorithm,
          fps: this.fpsSmooth,
          target_fps: this.config.targetFps,
          tracks: visibleTracks.map((t) => ({
            id: t.id,
            className: t.className,
            score: t.score,
            bbox: t.bbox,
            matchStage: t.matchStage,
            embedding: t.embedding || null,
          })),
          image_b64: imageB64,
          upload_to_gcs: true,
        }),
      });
      const data = await res.json();
      this.toast(`Frame saved -> ${data.gcs_uri}`);
      this.logConsole(JSON.stringify(data, null, 2));
      this.refreshArchitectureStatus();
    } catch (e) {
      this.toast(`Upload failed: ${e.message}`, true);
      this.logConsole(`[ERROR] ${e.message}`);
    }
  }

  async flushBigQuery() {
    this.logConsole('[BIGQUERY] Committing queued tracking rows via free batch load job...');
    try {
      const res = await fetch('/api/bigquery/flush', { method: 'POST' });
      const data = await res.json();
      this.toast(`BigQuery Flush: ${data.flushed} rows committed (Total: ${data.total_datalake_rows})`);
      this.logConsole(JSON.stringify(data, null, 2));
      this.refreshArchitectureStatus();
    } catch (e) {
      this.toast(`BigQuery error: ${e.message}`, true);
      this.logConsole(`[ERROR] ${e.message}`);
    }
  }

  async runDataflowPipeline() {
    this.toast('Executing Beam / Dataflow class partitioner...');
    this.logConsole('[DATAFLOW / BEAM] Running BigQuery -> Class-wise GCS Retrain Partitioner...');
    try {
      const res = await fetch('/api/dataflow/trigger?mode=local_direct', { method: 'POST' });
      const data = await res.json();
      this.toast(data.ok ? 'Dataflow class-wise GCS manifests generated' : 'Dataflow warning — check console', !data.ok);
      this.logConsole(data.stdout || data.stderr || JSON.stringify(data, null, 2));
      this.refreshArchitectureStatus();
    } catch (e) {
      this.toast(`Dataflow error: ${e.message}`, true);
      this.logConsole(`[ERROR] ${e.message}`);
    }
  }

  async runMlflowPipeline() {
    this.toast('Running MLflow dataset evaluation...');
    this.logConsole('[MLFLOW] Evaluating class-wise GCS dataset & logging model artifact...');
    try {
      const res = await fetch('/api/mlflow/trigger', { method: 'POST' });
      const data = await res.json();
      this.toast(data.ok ? 'MLflow retrain run logged & artifact registered' : 'MLflow error', !data.ok);
      this.logConsole(data.stdout || data.stderr || JSON.stringify(data, null, 2));
      this.refreshArchitectureStatus();
    } catch (e) {
      this.toast(`MLflow error: ${e.message}`, true);
      this.logConsole(`[ERROR] ${e.message}`);
    }
  }

  logConsole(text) {
    const el = document.getElementById('archActionConsole');
    if (el) {
      const ts = new Date().toISOString().slice(11, 19);
      el.textContent = `[${ts} UTC] ${text}`;
    }
  }

  renderInspectedNodeJson() {
    if (!this.lastArchPayload) return;
    const cells = this.lastArchPayload.cells;
    const key = this.inspectedNodeKey;
    document.getElementById('inspectedNodeTitle').textContent = key.toUpperCase();

    let viewObj = cells[key];
    if (key === 'tracker_core') {
      viewObj = {
        component: 'Stateless MOT Inference & Association Service',
        active_algorithm: this.config.algorithm,
        thresholds: {
          tau_high: this.config.highThresh,
          tau_low: this.config.lowThresh,
          iou_gate: this.config.iouThresh,
        },
        tensorrt_triton_optional: this.lastArchPayload.optional_flags.tensorrt_triton_enabled,
        kubernetes_manifest: 'k8s/gke-deployment.yaml',
      };
    }

    document.getElementById('archLiveJson').textContent = JSON.stringify(viewObj || cells, null, 2);
  }

  async refreshArchitectureStatus() {
    try {
      const res = await fetch('/api/architecture/status');
      if (!res.ok) return;
      const data = await res.json();
      this.lastArchPayload = data;
      const cells = data.cells;

      const redisOk = cells.redis.connected;
      document.getElementById('redisDot').className = redisOk ? 'led ok' : 'led led-amber';
      document.getElementById('backendStatusText').textContent = redisOk
        ? `REDIS: ${cells.redis.keys_count} KEYS`
        : 'REDIS: OFFLINE';
      this.redisWritesDisplay = cells.redis.total_writes || 0;

      // Right Ledger
      document.getElementById('quickSqliteCount').textContent = String(cells.edge_sqlite.total_buffered_events);
      document.getElementById('quickBqQueue').textContent = `${cells.bigquery.buffered_rows} rows`;
      document.getElementById('quickVectorCount').textContent = String(cells.vector_db.active_embeddings);

      // Topology DAG Micro-Readouts
      document.getElementById('dagSqliteKv').textContent = `${cells.edge_sqlite.total_buffered_events} buffered · ${cells.edge_sqlite.uploaded_to_gcs} synced`;

      const gcsBadge = document.getElementById('dagGcsBadge');
      gcsBadge.textContent = cells.gcs_storage.raw_bucket_ready ? 'ONLINE' : 'AUTH PEND';
      gcsBadge.className = `node-state ${cells.gcs_storage.raw_bucket_ready ? 'state-live' : ''}`;
      document.getElementById('dagGcsKv').textContent = `${cells.gcs_storage.raw_objects_count} objects`;

      const redisBadge = document.getElementById('dagRedisBadge');
      redisBadge.textContent = redisOk ? 'R/W LIVE' : 'DOWN';
      redisBadge.className = `node-state ${redisOk ? 'state-live' : ''}`;
      document.getElementById('dagRedisKv').textContent = `${cells.redis.total_writes} ops · ${cells.redis.keys_count || 0} keys`;

      document.getElementById('dagVecKv').textContent = `${cells.vector_db.active_embeddings} vectors`;

      if (cells.pubsub) {
        const pubInEl = document.getElementById('dagPubsubInKv');
        const pubOutEl = document.getElementById('dagPubsubOutKv');
        if (pubInEl) pubInEl.textContent = `${cells.pubsub.published_ingest_events} events`;
        if (pubOutEl) pubOutEl.textContent = `${cells.pubsub.published_result_events} results`;
      }

      const bqBadge = document.getElementById('dagBqBadge');
      bqBadge.textContent = cells.bigquery.table_ready ? 'ONLINE ₹0' : 'BATCH ₹0';
      bqBadge.className = `node-state ${cells.bigquery.table_ready ? 'state-live' : ''}`;
      document.getElementById('dagBqKv').textContent = `Queue: ${cells.bigquery.buffered_rows} · Flushed: ${cells.bigquery.session_flushed_rows}`;

      this.renderInspectedNodeJson();
    } catch (e) {
      document.getElementById('backendStatusText').textContent = 'API: OFFLINE';
    }
  }
}

window.addEventListener('DOMContentLoaded', () => {
  window.adminApp = new MultiCameraAdminApp();
});
