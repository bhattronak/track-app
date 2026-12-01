"""
GKE -> VECTOR DB:
Stores normalized object appearance embeddings extracted during detection/DeepSORT
and supports fast cosine-similarity nearest-neighbor lookup for cross-camera Re-ID.
"""
import time
from typing import Dict, Any, List, Optional
import numpy as np


class InMemoryVectorDB:
    def __init__(self, max_vectors: int = 2000):
        self.max_vectors = max_vectors
        self.records: List[Dict[str, Any]] = []
        self.total_indexed = 0
        self.total_queries = 0

    def upsert(
        self,
        camera_id: str,
        track_id: int,
        class_name: str,
        embedding: List[float],
    ):
        if not embedding:
            return
        vec = np.array(embedding, dtype=np.float32)
        norm = float(np.linalg.norm(vec))
        if norm > 1e-6:
            vec = vec / norm

        # Update existing record for (camera_id, track_id) or insert new
        for rec in self.records:
            if rec["camera_id"] == camera_id and rec["track_id"] == track_id:
                rec["vector"] = 0.8 * rec["vector"] + 0.2 * vec
                rec["updated_at"] = time.time()
                return

        self.records.append(
            {
                "id": f"{camera_id}_T{track_id}",
                "camera_id": camera_id,
                "track_id": track_id,
                "class_name": class_name,
                "vector": vec,
                "updated_at": time.time(),
            }
        )
        self.total_indexed += 1
        if len(self.records) > self.max_vectors:
            self.records.pop(0)

    def search_similar(
        self,
        query_embedding: List[float],
        class_name: Optional[str] = None,
        top_k: int = 5,
    ) -> List[Dict[str, Any]]:
        self.total_queries += 1
        if not self.records or not query_embedding:
            return []

        q = np.array(query_embedding, dtype=np.float32)
        q_norm = float(np.linalg.norm(q))
        if q_norm > 1e-6:
            q = q / q_norm

        scored = []
        for rec in self.records:
            if class_name and rec["class_name"] != class_name:
                continue
            if len(rec["vector"]) != len(q):
                continue
            sim = float(np.dot(q, rec["vector"]))
            scored.append(
                {
                    "id": rec["id"],
                    "camera_id": rec["camera_id"],
                    "track_id": rec["track_id"],
                    "class_name": rec["class_name"],
                    "cosine_similarity": round(sim, 4),
                }
            )
        scored.sort(key=lambda x: x["cosine_similarity"], reverse=True)
        return scored[:top_k]

    def get_stats(self) -> Dict[str, Any]:
        per_class: Dict[str, int] = {}
        for r in self.records:
            per_class[r["class_name"]] = per_class.get(r["class_name"], 0) + 1
        return {
            "engine": "Cosine Vector Store (NumPy / Re-ID Ready)",
            "active_embeddings": len(self.records),
            "total_indexed": self.total_indexed,
            "total_queries": self.total_queries,
            "per_class": per_class,
        }
