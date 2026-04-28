// ============================
// Kafka Demo Dashboard - App JS
// ============================

const API_BASE = '';
let eventSource = null;
let logs = [];
let currentFilter = 'all';
let logCounter = 0;

// ==================== SSE Connection ====================

function connectSSE() {
    if (eventSource) {
        eventSource.close();
    }

    eventSource = new EventSource(`${API_BASE}/api/events`);

    eventSource.addEventListener('log', (event) => {
        try {
            const logEvent = JSON.parse(event.data);
            addLogEntry(logEvent);
        } catch (e) {
            console.error('Failed to parse SSE event:', e);
        }
    });

    eventSource.onopen = () => {
        updateConnectionStatus(true);
        console.log('SSE connected');
    };

    eventSource.onerror = () => {
        updateConnectionStatus(false);
        console.warn('SSE connection error. Retrying...');
    };
}

function updateConnectionStatus(connected) {
    const statusEl = document.getElementById('connectionStatus');
    const dotEl = statusEl.querySelector('.status-dot');
    const textEl = statusEl.querySelector('.status-text');

    if (connected) {
        dotEl.className = 'status-dot connected';
        textEl.textContent = 'Connected';
    } else {
        dotEl.className = 'status-dot disconnected';
        textEl.textContent = 'Disconnected';
    }
}

// ==================== Log Management ====================

function addLogEntry(event) {
    logCounter++;
    const entry = {
        id: logCounter,
        ...event,
        time: new Date(event.timestamp)
    };
    logs.push(entry);

    // Update counter
    document.getElementById('logCount').textContent = `${logs.length} events`;

    // Render if matches filter
    if (currentFilter === 'all' || currentFilter === event.scenario) {
        renderLogEntry(entry);
    }

    // Auto-scroll
    const logBody = document.getElementById('logBody');
    requestAnimationFrame(() => {
        logBody.scrollTop = logBody.scrollHeight;
    });
}

function renderLogEntry(entry) {
    const logBody = document.getElementById('logBody');

    // Remove empty state
    const emptyState = logBody.querySelector('.log-empty');
    if (emptyState) {
        emptyState.remove();
    }

    const el = document.createElement('div');
    el.className = 'log-entry';
    el.dataset.scenario = entry.scenario;

    const time = entry.time.toLocaleTimeString('vi-VN', {
        hour: '2-digit',
        minute: '2-digit',
        second: '2-digit'
    });

    const levelClass = entry.level.toLowerCase();

    el.innerHTML = `
        <span class="log-time">${time}</span>
        <span class="log-badge ${levelClass}">${entry.level}</span>
        <span class="log-source">${escapeHtml(entry.source)}</span>
        <span class="log-message">${escapeHtml(entry.message)}</span>
        <span class="log-scenario">${entry.scenario}</span>
    `;

    logBody.appendChild(el);
}

function clearLogs() {
    logs = [];
    logCounter = 0;
    const logBody = document.getElementById('logBody');
    logBody.innerHTML = `
        <div class="log-empty">
            <div class="empty-icon">📡</div>
            <p>Waiting for events...</p>
            <p class="empty-hint">Click a scenario on the left to start</p>
        </div>
    `;
    document.getElementById('logCount').textContent = '0 events';
}

function setFilter(filter) {
    currentFilter = filter;

    // Update active filter button
    document.querySelectorAll('.filter-btn').forEach(btn => {
        btn.classList.toggle('active', btn.dataset.filter === filter);
    });

    // Re-render logs
    const logBody = document.getElementById('logBody');
    logBody.innerHTML = '';

    const filteredLogs = filter === 'all'
        ? logs
        : logs.filter(l => l.scenario === filter);

    if (filteredLogs.length === 0) {
        logBody.innerHTML = `
            <div class="log-empty">
                <div class="empty-icon">🔍</div>
                <p>No events for "${filter}"</p>
                <p class="empty-hint">Try running the scenario first</p>
            </div>
        `;
        return;
    }

    filteredLogs.forEach(entry => renderLogEntry(entry));

    // Scroll to bottom
    requestAnimationFrame(() => {
        logBody.scrollTop = logBody.scrollHeight;
    });
}

// ==================== API Calls ====================

async function apiCall(url, options = {}) {
    try {
        const response = await fetch(`${API_BASE}${url}`, {
            method: 'POST',
            ...options
        });
        if (!response.ok) {
            throw new Error(`HTTP ${response.status}: ${response.statusText}`);
        }
        return await response.json();
    } catch (error) {
        console.error('API call failed:', error);
        addLogEntry({
            scenario: 'system',
            level: 'ERROR',
            source: 'Dashboard',
            message: `API call failed: ${error.message}`,
            timestamp: Date.now()
        });
    }
}

// Scenario triggers
function triggerBasic() {
    const message = document.getElementById('basicMessage').value || 'Hello Kafka!';
    apiCall(`/api/demo/basic?message=${encodeURIComponent(message)}`);
}

function triggerConsumerGroup() {
    const count = document.getElementById('groupCount').value || 10;
    apiCall(`/api/demo/consumer-group?count=${count}`);
}

function triggerDeserialization() {
    apiCall('/api/demo/deserialization-error');
}

function triggerRetryDlt(willFail) {
    apiCall(`/api/demo/retry-dlt?willFail=${willFail}`);
}

function triggerDeliveryAtLeastOnce() {
    apiCall('/api/demo/delivery/at-least-once');
}

function triggerDeliveryTx() {
    const count = 3;
    apiCall(`/api/demo/delivery/transactional?count=${count}`);
}

function triggerPoisonPill() {
    apiCall('/api/demo/poison-pill');
}

function triggerIdempotent() {
    const count = document.getElementById('dupCount').value || 5;
    apiCall(`/api/demo/idempotent?duplicateCount=${count}`);
}

function resetIdempotency() {
    apiCall('/api/demo/idempotent/reset');
}

function triggerOrdering() {
    const steps = document.getElementById('orderSteps').value || 5;
    apiCall(`/api/demo/ordering?steps=${steps}`);
}

function triggerBackpressure() {
    const count = document.getElementById('burstCount').value || 30;
    apiCall(`/api/demo/backpressure?count=${count}`);
}

function triggerSchemaEvolution() {
    apiCall('/api/demo/schema-evolution');
}

// ==================== Utility ====================

function escapeHtml(text) {
    const div = document.createElement('div');
    div.textContent = text;
    return div.innerHTML;
}

// ==================== Init ====================

document.addEventListener('DOMContentLoaded', () => {
    connectSSE();

    // Highlight active scenario card on click
    document.querySelectorAll('.scenario-card').forEach(card => {
        card.addEventListener('click', (e) => {
            // Don't highlight if clicking button or input
            if (e.target.closest('button') || e.target.closest('input')) return;
            
            const scenario = card.dataset.scenario;
            if (scenario) {
                setFilter(scenario);
            }
        });
    });
});

// Reconnect on visibility change
document.addEventListener('visibilitychange', () => {
    if (document.visibilityState === 'visible' && (!eventSource || eventSource.readyState === EventSource.CLOSED)) {
        connectSSE();
    }
});
