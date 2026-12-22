(() => {
    const $ = id => document.getElementById(id);

    const requireElement = id => {
        const element = $(id);
        if (!element) {
            throw new Error(
                `The page is missing the required element #${id}. Make sure index.html is the matching version.`
            );
        }
        return element;
    };

    const city = requireElement('city');
    const stopInput = $('stopInput');
    const stopSuggestions = $('stopSuggestions');
    const searchButton = $('search');
    const earlierButton = $('earlier');
    const meta = $('meta');

    let selectedStop = null;
    let stopItems = [];
    let earlierBeforeEpoch = null;
    let stopTimer = null;
    let stopRequest = 0;
    let departureFilters = null;

    function updateDevOptions() {
        const stopJson = $('devStopJson');
        const stopsRequest = $('devStopsRequest');
        const departureRequest = $('devDepartureRequest');
        const departureCurl = $('devDepartureCurl');

        if (!stopJson || !stopsRequest || !departureRequest || !departureCurl) {
            return;
        }

        stopJson.textContent = selectedStop
            ? JSON.stringify(selectedStop, null, 2)
            : 'No stop selected.';

        const lookup = new URLSearchParams();

        if (stopInput.value.trim()) {
            lookup.set('q', stopInput.value.trim());
        }

        if (city.value) {
            lookup.set('city', city.value);
        }

        lookup.set('limit', '50');

        stopsRequest.textContent = `GET /api/stops?${lookup.toString()}`;

        if (!selectedStop) {
            departureRequest.textContent = 'Select a stop to generate the request.';
            departureCurl.textContent = '# Select a stop first';
            return;
        }

        const params = new URLSearchParams({
            stop_id: selectedStop.stop_id
        });

        if (
            selectedStop.direction_id !== null &&
            selectedStop.direction_id !== undefined &&
            selectedStop.direction_id !== ''
        ) {
            params.set('direction_id', selectedStop.direction_id);
        }

        const relativeUrl = `/api/departures?${params.toString()}`;

        departureRequest.textContent = `GET ${relativeUrl}`;

        const origin = window.location.origin;

        departureCurl.textContent =
            `curl -G '${origin}/api/departures' \\
  --data-urlencode 'stop_id=${selectedStop.stop_id}'` +
            (
                selectedStop.direction_id !== null &&
                selectedStop.direction_id !== undefined &&
                selectedStop.direction_id !== ''
                    ? ` \\
  --data-urlencode 'direction_id=${selectedStop.direction_id}'`
                    : ''
            );
    }

    [
        'city',
        'stopInput',
        'stopSuggestions',
        'stopHelp',
        'stopField',
        'selectedStop',
        'searchSection',
        'search',
        'meta',
        'departureSection',
        'boardSubtitle',
        'earlier',
        'earlierMeta',
        'earlierHeading',
        'earlierResults',
        'departureDivider',
        'departureResults'
    ].forEach(requireElement);

    async function getJSON(url) {
        const response = await fetch(url);

        let data;

        try {
            data = await response.json();
        } catch (_) {
            throw new Error(`Server returned HTTP ${response.status}`);
        }

        if (!response.ok) {
            throw new Error(
                data.detail || response.statusText || 'Request failed'
            );
        }

        return data;
    }

    function cityParams() {
        const params = new URLSearchParams();

        if (city.value) {
            params.set('city', city.value);
        }

        return params;
    }

    function stopLabel(stop) {
        return [
            stop.stop_name,
            stop.towards_station
                ? `towards ${stop.towards_station}`
                : '',
            stop.platform_code
                ? `Platform ${stop.platform_code}`
                : '',
            stop.city || ''
        ].filter(Boolean).join(' · ');
    }

    function renderStopMenu() {
        const query = stopInput.value.trim().toLocaleLowerCase();

        stopSuggestions.replaceChildren();

        const matches = stopItems
            .filter(item =>
                stopLabel(item).toLocaleLowerCase().includes(query)
            )
            .slice(0, 100);

        if (!matches.length) {
            const empty = document.createElement('p');

            empty.className = 'px-3 py-3 text-sm text-slate-400';
            empty.textContent = 'No stops match that search.';

            stopSuggestions.appendChild(empty);
        } else {
            for (const stop of matches) {
                const button = document.createElement('button');

                button.type = 'button';
                button.className =
                    'suggestion rounded-lg px-3 py-2.5 text-sm text-slate-100';

                button.textContent = stopLabel(stop);

                button.addEventListener('click', () => chooseStop(stop));

                stopSuggestions.appendChild(button);
            }
        }

        stopSuggestions.classList.remove('hidden');
    }

    async function loadCities() {
        const data = await getJSON('/api/cities');

        for (const item of data.cities) {
            const option = document.createElement('option');

            option.value = item.city;
            option.textContent =
                `${item.city} (${item.stop_count} stops)`;

            city.appendChild(option);
        }
    }

    async function findStops() {
        const id = ++stopRequest;
        const query = stopInput.value.trim();

        selectedStop = null;
        departureFilters = null;

        $('searchSection').classList.add('hidden');
        $('selectedStop').classList.add('hidden');
        $('departureSection').classList.add('hidden');

        if (query.length < 2) {
            stopSuggestions.classList.add('hidden');

            $('stopHelp').textContent =
                'Start typing at least two characters and choose a stop.';

            return;
        }

        $('stopHelp').textContent = 'Searching stops…';

        const params = cityParams();

        params.set('q', query);
        params.set('limit', '50');

        updateDevOptions();

        try {
            const data = await getJSON(
                '/api/stops?' + params.toString()
            );

            if (id !== stopRequest) return;

            stopItems = data.stops;

            renderStopMenu();

            $('stopHelp').textContent =
                `${data.count} matching stops. Select your departure stop.`;

        } catch (error) {
            if (id === stopRequest) {
                $('stopHelp').textContent = error.message;
            }
        }
    }

    function resetBoard() {
        $('departureSection').classList.add('hidden');
        $('departureResults').replaceChildren();

        earlierButton.classList.add('hidden');

        $('earlierMeta').textContent = '';

        earlierBeforeEpoch = null;
    }

    function chooseStop(stop) {
        selectedStop = stop;
        departureFilters = null;

        stopInput.value = stopLabel(stop);

        stopSuggestions.classList.add('hidden');

        $('stopHelp').textContent = 'Departure stop selected.';

        $('selectedStop').textContent =
            `Departure stop selected: ${stopLabel(stop)}`;

        $('selectedStop').classList.remove('hidden');
        $('searchSection').classList.remove('hidden');

        meta.textContent = stop.towards_station
            ? `Ready to search departures towards ${stop.towards_station}.`
            : 'Ready to search departures from this stop.';

        resetBoard();
        updateDevOptions();
    }

    function addDepartureRow(
        item,
        targetId = 'departureResults',
        atTop = false
    ) {
        const row = document.createElement('div');

        row.className =
            'departure-row grid grid-cols-[76px_54px_minmax(0,1fr)] items-center gap-3 border-b border-slate-800 px-4 py-4 last:border-b-0 sm:grid-cols-[90px_64px_minmax(0,1fr)_auto]';

        row.style.animationDelay =
            `${Math.min(requireElement(targetId).children.length, 10) * 35}ms`;

        const time = document.createElement('div');

        time.className =
            'text-2xl font-bold tabular-nums tracking-tight text-white';

        time.textContent =
            item.expected_departure_time_display ||
            item.departure_time_display;

        if (item.realtime_status === 'cancelled') {
            time.textContent = '—';
        }

        const line = document.createElement('div');

        line.className =
            'rounded-lg bg-blue-500/15 px-2 py-2 text-center text-base font-bold text-blue-300';

        line.textContent = item.route_number || '—';

        const info = document.createElement('div');

        info.className = 'min-w-0';

        const destination = document.createElement('p');

        destination.className =
            'truncate font-semibold text-slate-100';

        destination.textContent =
            item.destination || 'Destination not listed';

        const detail = document.createElement('p');

        detail.className = 'mt-1 text-xs text-slate-400';

        const liveLabel =
            item.realtime_status === 'updated'
                ? (
                    `Live${
                        item.delay_seconds > 0
                            ? ` · +${Math.round(item.delay_seconds / 60)} min`
                            : item.delay_seconds < 0
                                ? ` · ${Math.round(item.delay_seconds / 60)} min`
                                : ' · on time'
                    }`
                )
                : item.realtime_status === 'cancelled'
                    ? 'CANCELLED'
                    : item.realtime_status === 'skipped'
                        ? 'STOP SKIPPED'
                        : item.realtime_status === 'no_data'
                            ? 'Live data unavailable'
                            : 'Scheduled · no live update';

        const scheduledLabel =
            item.expected_departure_time_display &&
            item.expected_departure_time_display !==
            item.scheduled_departure_time_display
                ? `Scheduled ${item.scheduled_departure_time_display}`
                : '';

        detail.textContent = [
            liveLabel,
            scheduledLabel,
            item.mode,
            item.agency_name,
            item.platform_code
                ? `Platform ${item.platform_code}`
                : '',
            item.service_date !== new Date().toLocaleDateString('en-CA')
                ? item.service_date
                : ''
        ].filter(Boolean).join(' · ');

        info.append(destination, detail);

        const date = document.createElement('div');

        date.className =
            'hidden text-right text-xs text-slate-500 sm:block';

        date.textContent = item.service_date;

        row.append(time, line, info, date);

        if (atTop) {
            requireElement(targetId).prepend(row);
        } else {
            requireElement(targetId).appendChild(row);
        }
    }

    function renderDepartures(data, append = false) {
        if (!append) {
            $('departureResults').replaceChildren();
            $('earlierResults').replaceChildren();

            $('earlierResults').classList.add('hidden');
            $('earlierHeading').classList.add('hidden');
            $('departureDivider').classList.add('hidden');
        }

        if (!data.departures.length && !append) {
            const empty = document.createElement('p');

            empty.className =
                'px-4 py-8 text-center text-sm text-slate-400';

            empty.textContent =
                'No upcoming scheduled departures were found for this stop and direction.';

            requireElement('departureResults').appendChild(empty);

        } else {
            data.departures.forEach(item => addDepartureRow(item));
        }

        $('boardSubtitle').textContent =
            `${data.stop.stop_name}` +
            `${data.stop.city ? ` · ${data.stop.city}` : ''}` +
            `${selectedStop?.towards_station
                ? ` — towards ${selectedStop.towards_station}`
                : ''}`;

        earlierBeforeEpoch = data.next_before_epoch;

        earlierButton.classList.toggle(
            'hidden',
            !data.earlier_available
        );

        $('earlierMeta').textContent =
            data.earlier_available
                ? (
                    append
                        ? 'More earlier departures are available.'
                        : 'Earlier scheduled departures from today are available.'
                )
                : 'No earlier departures available today.';

        $('departureSection').classList.remove('hidden');
    }

    async function searchDepartures() {
        if (!selectedStop) return;

        departureFilters = {
            stop_id: selectedStop.stop_id
        };

        if (
            selectedStop.direction_id !== null &&
            selectedStop.direction_id !== undefined &&
            selectedStop.direction_id !== ''
        ) {
            departureFilters.direction_id = selectedStop.direction_id;
        }

        updateDevOptions();

        searchButton.disabled = true;

        earlierButton.classList.add('hidden');

        meta.textContent =
            'Finding upcoming scheduled departures…';

        $('departureSection').classList.remove('hidden');

        $('earlierResults').replaceChildren();
        $('earlierResults').classList.add('hidden');

        $('earlierHeading').classList.add('hidden');
        $('departureDivider').classList.add('hidden');

        $('departureResults').innerHTML =
            '<p class="px-4 py-8 text-center text-sm text-slate-400">Loading departures…</p>';

        try {
            const params = new URLSearchParams(departureFilters);

            const data = await getJSON(
                '/api/departures?' + params.toString()
            );

            renderDepartures(data);

            meta.textContent =
                `${data.count} upcoming departures found. ` +
                'Live predictions are shown where OVapi provides them.';

        } catch (error) {
            meta.textContent = error.message;
            $('departureResults').replaceChildren();

        } finally {
            searchButton.disabled = false;
        }
    }

    async function loadEarlier() {
        if (!departureFilters || !earlierBeforeEpoch) return;

        earlierButton.disabled = true;
        earlierButton.textContent = 'Loading…';

        const params = new URLSearchParams({
            ...departureFilters,
            before_epoch: String(earlierBeforeEpoch)
        });

        try {
            const data = await getJSON(
                '/api/departures?' + params.toString()
            );

            const oldRows = data.departures;

            // Each page is older than the previous one, so it goes on top.
            // Adding its rows last to first keeps them in time order.
            [...oldRows].reverse().forEach(item =>
                addDepartureRow(item, 'earlierResults', true)
            );

            if (oldRows.length) {
                $('earlierHeading').classList.remove('hidden');
                $('earlierResults').classList.remove('hidden');
                $('departureDivider').classList.remove('hidden');
            }

            earlierBeforeEpoch = data.next_before_epoch;

            earlierButton.classList.toggle(
                'hidden',
                !data.earlier_available || !oldRows.length
            );

            $('earlierMeta').textContent =
                data.earlier_available
                    ? 'More earlier departures are available.'
                    : 'No more earlier departures available today.';

        } catch (error) {
            $('earlierMeta').textContent = error.message;

        } finally {
            earlierButton.disabled = false;
            earlierButton.textContent = 'See earlier departures';
        }
    }

    stopInput.addEventListener('input', () => {
        selectedStop = null;
        departureFilters = null;

        $('searchSection').classList.add('hidden');
        $('selectedStop').classList.add('hidden');

        resetBoard();

        clearTimeout(stopTimer);

        stopTimer = setTimeout(findStops, 220);
    });

    stopInput.addEventListener('focus', () => {
        if (
            stopItems.length &&
            stopInput.value.trim().length >= 2 &&
            !selectedStop
        ) {
            renderStopMenu();
        }
    });

    city.addEventListener('change', () => {
        stopItems = [];

        if (stopInput.value.trim().length >= 2) {
            findStops();
        }
    });

    document.addEventListener('click', event => {
        if (!$('stopField').contains(event.target)) {
            stopSuggestions.classList.add('hidden');
        }
    });

    searchButton.addEventListener('click', searchDepartures);
    earlierButton.addEventListener('click', loadEarlier);

    const copyCurlButton = $('copyDepartureCurl');

    if (copyCurlButton) {
        copyCurlButton.addEventListener('click', async () => {
            const text = $('devDepartureCurl')?.textContent || '';

            try {
                await navigator.clipboard.writeText(text);

                $('devCopyStatus').textContent =
                    'cURL command copied.';

            } catch (_) {
                $('devCopyStatus').textContent =
                    'Clipboard access unavailable. Select and copy the cURL text manually.';
            }
        });
    }

    stopInput.addEventListener('input', updateDevOptions);
    city.addEventListener('change', updateDevOptions);

    updateDevOptions();

    loadCities().catch(error => {
        $('stopHelp').textContent = error.message;
    });
})();
