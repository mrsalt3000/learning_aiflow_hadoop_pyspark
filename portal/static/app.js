async function refreshStatuses() {
  try {
    const response = await fetch("/api/status", { headers: { Accept: "application/json" } });
    if (!response.ok) throw new Error("HTTP " + response.status);
    const data = await response.json();
    for (const service of data.services) {
      const dot = document.querySelector(`[data-status-for="${service.id}"]`);
      if (dot) {
        dot.className = "dot " + service.status;
        dot.title = service.detail;
      }
      const detail = document.querySelector(`[data-detail-for="${service.id}"]`);
      if (detail) detail.textContent = service.detail;
    }
  } catch (error) {
    document.querySelectorAll("[data-status-for]").forEach((dot) => {
      dot.className = "dot down";
      dot.title = "portal: " + error.message;
    });
  }
}

refreshStatuses();
setInterval(refreshStatuses, 15000);

const filterState = { topic: "all", difficulty: "all", status: "all" };

function applyFilters() {
  const cards = Array.from(document.querySelectorAll(".task-card"));
  let visible = 0;
  for (const card of cards) {
    const topicOk = filterState.topic === "all" || card.dataset.topic === filterState.topic;
    const difficultyOk =
      filterState.difficulty === "all" || card.dataset.difficulty === filterState.difficulty;
    let statusOk = true;
    if (filterState.status === "solved") statusOk = card.dataset.solved === "1";
    if (filterState.status === "unsolved") statusOk = card.dataset.solved === "0";
    const show = topicOk && difficultyOk && statusOk;
    card.hidden = !show;
    if (show) visible += 1;
  }
  const empty = document.getElementById("task-empty");
  if (empty) empty.hidden = visible > 0;
}

document.querySelectorAll("[data-filter]").forEach((button) => {
  button.addEventListener("click", () => {
    const type = button.dataset.filter;
    filterState[type] = button.dataset.value;
    document
      .querySelectorAll(`[data-filter="${type}"]`)
      .forEach((item) => item.classList.toggle("active", item === button));
    applyFilters();
  });
});

const solveButton = document.getElementById("solve-btn");
if (solveButton) {
  solveButton.addEventListener("click", async () => {
    const solved = solveButton.dataset.solved !== "true";
    solveButton.disabled = true;
    try {
      const response = await fetch(`/api/tasks/${solveButton.dataset.taskId}/solved`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ solved }),
      });
      if (!response.ok) throw new Error("HTTP " + response.status);
      window.location.reload();
    } catch (error) {
      solveButton.disabled = false;
      window.alert("Не удалось сохранить прогресс: " + error.message);
    }
  });
}
