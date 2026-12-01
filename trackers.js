/**
 * Multi-Object Tracking Core Engine:
 * Implements:
 *  1. Constant-Velocity 2D Kalman Filter for bounding boxes [cx, cy, w, h, vx, vy, vw, vh]
 *  2. Appearance Feature Extractor (Color/Spatial Normalized Histogram) + Cosine Distance for DeepSORT
 *  3. Optimal Greedy / Hungarian Bipartite Assignment with IoU + Appearance Gating
 *  4. Unified MOT Engine supporting:
 *     - ByteTrack (Two-stage association: D_high >= tau_high, then D_low in [tau_low, tau_high))
 *     - SORT (Single-stage Kalman + IoU matching on D_high only)
 *     - DeepSORT (Kalman + Cascaded Appearance Cosine Similarity + IoU fusion)
 */

class KalmanBoxTracker {
  constructor(bbox) {
    // bbox: [x, y, w, h]
    const cx = bbox[0] + bbox[2] / 2;
    const cy = bbox[1] + bbox[3] / 2;
    this.state = [cx, cy, bbox[2], bbox[3], 0, 0, 0, 0];
    // Covariance gains (alpha-beta-gamma style damped constant-velocity filter)
    this.posAlpha = 0.65;
    this.velBeta = 0.30;
    this.sizeAlpha = 0.55;
  }

  predict() {
    // Advance state by velocity with slight damping on size velocity
    this.state[0] += this.state[4];
    this.state[1] += this.state[5];
    this.state[2] = Math.max(8, this.state[2] + this.state[6] * 0.5);
    this.state[3] = Math.max(8, this.state[3] + this.state[7] * 0.5);
    // Damping velocities slightly so lost tracks don't fly off screen indefinitely
    this.state[4] *= 0.94;
    this.state[5] *= 0.94;
    this.state[6] *= 0.80;
    this.state[7] *= 0.80;
    return this.getBBox();
  }

  update(bbox) {
    const cx = bbox[0] + bbox[2] / 2;
    const cy = bbox[1] + bbox[3] / 2;
    const w = bbox[2];
    const h = bbox[3];

    const dx = cx - this.state[0];
    const dy = cy - this.state[1];
    const dw = w - this.state[2];
    const dh = h - this.state[3];

    this.state[0] += this.posAlpha * dx;
    this.state[1] += this.posAlpha * dy;
    this.state[2] += this.sizeAlpha * dw;
    this.state[3] += this.sizeAlpha * dh;

    this.state[4] = (1 - this.velBeta) * this.state[4] + this.velBeta * dx;
    this.state[5] = (1 - this.velBeta) * this.state[5] + this.velBeta * dy;
    this.state[6] = (1 - this.velBeta) * this.state[6] + this.velBeta * dw;
    this.state[7] = (1 - this.velBeta) * this.state[7] + this.velBeta * dh;
  }

  getBBox() {
    const w = Math.max(8, this.state[2]);
    const h = Math.max(8, this.state[3]);
    return [this.state[0] - w / 2, this.state[1] - h / 2, w, h];
  }
}

function computeIoU(boxA, boxB) {
  const xA = Math.max(boxA[0], boxB[0]);
  const yA = Math.max(boxA[1], boxB[1]);
  const xB = Math.min(boxA[0] + boxA[2], boxB[0] + boxB[2]);
  const yB = Math.min(boxA[1] + boxA[3], boxB[1] + boxB[3]);

  const interW = Math.max(0, xB - xA);
  const interH = Math.max(0, yB - yA);
  const interArea = interW * interH;
  if (interArea <= 0) return 0;

  const areaA = boxA[2] * boxA[3];
  const areaB = boxB[2] * boxB[3];
  return interArea / Math.max(1e-6, areaA + areaB - interArea);
}

function cosineSimilarity(vecA, vecB) {
  if (!vecA || !vecB || vecA.length !== vecB.length) return 0;
  let dot = 0;
  let normA = 0;
  let normB = 0;
  for (let i = 0; i < vecA.length; i++) {
    dot += vecA[i] * vecB[i];
    normA += vecA[i] * vecA[i];
    normB += vecB[i] * vecB[i];
  }
  const denom = Math.sqrt(normA) * Math.sqrt(normB);
  return denom > 1e-6 ? dot / denom : 0;
}

/**
 * Extracts a lightweight 24-D spatial RGB appearance embedding from an offscreen canvas or synthetic feature
 * Used by DeepSORT to distinguish objects during crossings and long occlusions.
 */
function extractAppearanceEmbedding(ctx, bbox, canvasW, canvasH, syntheticColor = null) {
  if (syntheticColor) {
    // Deterministic normalized embedding from synthetic agent appearance
    return syntheticColor.slice();
  }
  if (!ctx) return null;
  try {
    const x = Math.max(0, Math.min(canvasW - 2, Math.floor(bbox[0])));
    const y = Math.max(0, Math.min(canvasH - 2, Math.floor(bbox[1])));
    const w = Math.max(2, Math.min(canvasW - x, Math.floor(bbox[2])));
    const h = Math.max(2, Math.min(canvasH - y, Math.floor(bbox[3])));
    // Sample upper and lower patches for spatial color layout (like torso vs legs)
    const imgData = ctx.getImageData(x, y, w, h).data;
    const hist = new Float32Array(24);
    const step = Math.max(4, Math.floor(imgData.length / 4 / 60) * 4);
    const halfBytes = Math.floor(imgData.length / 2);

    for (let i = 0; i < imgData.length; i += step) {
      const rBin = Math.min(3, imgData[i] >> 6);
      const gBin = Math.min(3, imgData[i + 1] >> 6);
      const bBin = Math.min(3, imgData[i + 2] >> 6);
      const offset = i < halfBytes ? 0 : 12;
      hist[offset + rBin] += 1;
      hist[offset + 4 + gBin] += 1;
      hist[offset + 8 + bBin] += 1;
    }
    let norm = 0;
    for (let i = 0; i < hist.length; i++) norm += hist[i] * hist[i];
    norm = Math.sqrt(norm) || 1;
    for (let i = 0; i < hist.length; i++) hist[i] /= norm;
    return Array.from(hist);
  } catch (e) {
    return null;
  }
}

class Track {
  constructor(id, det) {
    this.id = id;
    this.className = det.class;
    this.score = det.score;
    this.kalman = new KalmanBoxTracker(det.bbox);
    this.bbox = det.bbox.slice();
    this.predictedBBox = det.bbox.slice();
    this.age = 1;
    this.hits = 1;
    this.timeSinceUpdate = 0;
    this.matchStage = 'high'; // 'high' | 'low' | 'reid' | 'coasting'
    this.embedding = det.embedding ? det.embedding.slice() : null;
    this.groundTruthId = det.gtId ?? null;
    this.history = [this.getCenter()];
  }

  getCenter() {
    return [this.bbox[0] + this.bbox[2] / 2, this.bbox[1] + this.bbox[3] / 2];
  }

  predict() {
    this.age += 1;
    this.timeSinceUpdate += 1;
    this.predictedBBox = this.kalman.predict();
    this.bbox = this.predictedBBox.slice();
    return this.predictedBBox;
  }

  update(det, stageLabel = 'high') {
    this.kalman.update(det.bbox);
    this.bbox = this.kalman.getBBox();
    this.score = det.score;
    this.className = det.class;
    this.hits += 1;
    this.timeSinceUpdate = 0;
    this.matchStage = stageLabel;

    if (det.embedding) {
      if (!this.embedding) {
        this.embedding = det.embedding.slice();
      } else {
        // Exponential moving average of appearance gallery
        const alpha = 0.85;
        for (let i = 0; i < this.embedding.length; i++) {
          this.embedding[i] = alpha * this.embedding[i] + (1 - alpha) * det.embedding[i];
        }
      }
    }

    const c = this.getCenter();
    this.history.push(c);
    if (this.history.length > 38) {
      this.history.shift();
    }
  }
}

class MultiObjectTracker {
  constructor() {
    this.tracks = [];
    this.nextId = 1;
    this.lowStageRescues = 0;
    this.idSwitches = 0;
    this.gtLastTrackId = new Map();
  }

  reset() {
    this.tracks = [];
    this.nextId = 1;
    this.lowStageRescues = 0;
    this.idSwitches = 0;
    this.gtLastTrackId.clear();
  }

  /**
   * Matches a list of tracks and detections using a score matrix (higher is better)
   */
  associate(tracks, detections, minScoreThreshold, mode = 'iou') {
    if (tracks.length === 0 || detections.length === 0) {
      return {
        matches: [],
        unmatchedTrackIndices: tracks.map((_, i) => i),
        unmatchedDetIndices: detections.map((_, i) => i),
      };
    }

    const pairs = [];
    for (let tIdx = 0; tIdx < tracks.length; tIdx++) {
      const trk = tracks[tIdx];
      for (let dIdx = 0; dIdx < detections.length; dIdx++) {
        const det = detections[dIdx];
        if (trk.className !== det.class) continue;

        const iou = computeIoU(trk.predictedBBox, det.bbox);
        let sim = iou;

        if (mode === 'deepsort') {
          const appSim = (trk.embedding && det.embedding)
            ? cosineSimilarity(trk.embedding, det.embedding)
            : iou;
          // DeepSORT fuses spatial gate + appearance similarity
          // Allows recovery even if IoU is slightly lower when appearance strongly matches
          if (iou < minScoreThreshold * 0.45 && appSim < 0.82) continue;
          sim = 0.45 * iou + 0.55 * Math.max(0, appSim);
        } else {
          if (iou < minScoreThreshold) continue;
        }

        pairs.push({ tIdx, dIdx, sim, iou });
      }
    }

    // Sort descending by similarity score
    pairs.sort((a, b) => b.sim - a.sim);

    const matchedTracks = new Set();
    const matchedDets = new Set();
    const matches = [];

    for (const pair of pairs) {
      if (matchedTracks.has(pair.tIdx) || matchedDets.has(pair.dIdx)) continue;
      if (pair.sim < minScoreThreshold) continue;
      matchedTracks.add(pair.tIdx);
      matchedDets.add(pair.dIdx);
      matches.push(pair);
    }

    const unmatchedTrackIndices = [];
    for (let i = 0; i < tracks.length; i++) {
      if (!matchedTracks.has(i)) unmatchedTrackIndices.push(i);
    }

    const unmatchedDetIndices = [];
    for (let i = 0; i < detections.length; i++) {
      if (!matchedDets.has(i)) unmatchedDetIndices.push(i);
    }

    return { matches, unmatchedTrackIndices, unmatchedDetIndices };
  }

  /**
   * Step the tracker for one frame
   * @param {Array} detections - [{ bbox: [x,y,w,h], score: number, class: string, embedding?: number[], gtId?: number }]
   * @param {Object} config - { algorithm: 'bytetrack'|'sort'|'deepsort', highThresh: number, lowThresh: number, iouThresh: number, maxAge: number }
   */
  step(detections, config) {
    const {
      algorithm = 'bytetrack',
      highThresh = 0.5,
      lowThresh = 0.15,
      iouThresh = 0.25,
      maxAge = 30,
    } = config;

    // 1. Predict all existing tracks forward with Kalman Filter
    for (const trk of this.tracks) {
      trk.predict();
      trk.matchStage = 'coasting';
    }

    // 2. Partition detections into D_high and D_low
    const detsHigh = [];
    const detsLow = [];
    for (const det of detections) {
      if (det.score >= highThresh) {
        detsHigh.push(det);
      } else if (det.score >= lowThresh) {
        detsLow.push(det);
      }
    }

    if (algorithm === 'sort') {
      // SORT: Single-stage IoU matching on D_high only. Low-conf detections are ignored.
      // Also uses stricter lost-track pruning when occluded.
      const { matches, unmatchedDetIndices } = this.associate(
        this.tracks,
        detsHigh,
        iouThresh,
        'iou'
      );

      for (const m of matches) {
        this.tracks[m.tIdx].update(detsHigh[m.dIdx], 'high');
        this.recordGroundTruthCheck(this.tracks[m.tIdx], detsHigh[m.dIdx]);
      }

      // Initialize new tracks from unmatched high-confidence detections
      for (const dIdx of unmatchedDetIndices) {
        const newTrk = new Track(this.nextId++, detsHigh[dIdx]);
        this.recordGroundTruthCheck(newTrk, detsHigh[dIdx]);
        this.tracks.push(newTrk);
      }

      // SORT typically drops lost tracks faster than ByteTrack/DeepSORT
      const sortMaxAge = Math.min(maxAge, 10);
      this.tracks = this.tracks.filter((t) => t.timeSinceUpdate <= sortMaxAge);
    } else if (algorithm === 'deepsort') {
      // DeepSORT: Cascades recently matched tracks using Appearance Embedding + Motion IoU on D_high,
      // then matches older occluded tracks via appearance Re-ID.
      const activeTracks = this.tracks.filter((t) => t.timeSinceUpdate <= 2);
      const occludedTracks = this.tracks.filter((t) => t.timeSinceUpdate > 2);

      // Stage 1: Active tracks matched with Appearance + IoU fusion
      const stage1 = this.associate(
        activeTracks,
        detsHigh,
        iouThresh,
        'deepsort'
      );

      for (const m of stage1.matches) {
        activeTracks[m.tIdx].update(detsHigh[m.dIdx], 'high');
        this.recordGroundTruthCheck(activeTracks[m.tIdx], detsHigh[m.dIdx]);
      }

      const remainingDetsHigh = stage1.unmatchedDetIndices.map((idx) => detsHigh[idx]);
      const unassociatedActive = stage1.unmatchedTrackIndices.map((idx) => activeTracks[idx]);
      const reidPool = [...occludedTracks, ...unassociatedActive];

      // Stage 2: Re-ID appearance matching for occluded tracks
      const stage2 = this.associate(
        reidPool,
        remainingDetsHigh,
        Math.max(0.15, iouThresh * 0.75),
        'deepsort'
      );

      for (const m of stage2.matches) {
        reidPool[m.tIdx].update(remainingDetsHigh[m.dIdx], 'reid');
        this.recordGroundTruthCheck(reidPool[m.tIdx], remainingDetsHigh[m.dIdx]);
      }

      // Create new tracks from remaining high-conf detections
      for (const dIdx of stage2.unmatchedDetIndices) {
        const det = remainingDetsHigh[dIdx];
        const newTrk = new Track(this.nextId++, det);
        this.recordGroundTruthCheck(newTrk, det);
        this.tracks.push(newTrk);
      }

      this.tracks = this.tracks.filter((t) => t.timeSinceUpdate <= maxAge);
    } else {
      // ByteTrack:
      // Stage 1: Match all tracks with D_high using IoU
      const stage1 = this.associate(
        this.tracks,
        detsHigh,
        iouThresh,
        'iou'
      );

      for (const m of stage1.matches) {
        this.tracks[m.tIdx].update(detsHigh[m.dIdx], 'high');
        this.recordGroundTruthCheck(this.tracks[m.tIdx], detsHigh[m.dIdx]);
      }

      // Stage 2 (BYTE): Match remaining unmatched tracks with D_low (low-confidence boxes from occlusion/blur)
      const unmatchedTracks = stage1.unmatchedTrackIndices.map((idx) => this.tracks[idx]);
      const stage2 = this.associate(
        unmatchedTracks,
        detsLow,
        Math.max(0.15, iouThresh * 0.8),
        'iou'
      );

      for (const m of stage2.matches) {
        unmatchedTracks[m.tIdx].update(detsLow[m.dIdx], 'low');
        this.lowStageRescues += 1;
        this.recordGroundTruthCheck(unmatchedTracks[m.tIdx], detsLow[m.dIdx]);
      }

      // Initialize new tracks ONLY from unmatched D_high (never from noisy D_low)
      for (const dIdx of stage1.unmatchedDetIndices) {
        const det = detsHigh[dIdx];
        const newTrk = new Track(this.nextId++, det);
        this.recordGroundTruthCheck(newTrk, det);
        this.tracks.push(newTrk);
      }

      this.tracks = this.tracks.filter((t) => t.timeSinceUpdate <= maxAge);
    }

    return this.tracks;
  }

  recordGroundTruthCheck(track, det) {
    if (det.gtId == null) return;
    const prevId = this.gtLastTrackId.get(det.gtId);
    if (prevId != null && prevId !== track.id) {
      this.idSwitches += 1;
    }
    this.gtLastTrackId.set(det.gtId, track.id);
  }
}

window.MultiObjectTracker = MultiObjectTracker;
window.extractAppearanceEmbedding = extractAppearanceEmbedding;
