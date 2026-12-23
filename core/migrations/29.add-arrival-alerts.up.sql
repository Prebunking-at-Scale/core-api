BEGIN;

-- The ready-made alert "Narratives arriving in [language]" (docs/location-alerts-decisions.md):
-- one per person and organisation, off until they switch it on. No row means off, in the
-- organisation's language.
CREATE TABLE arrival_alerts (
    user_id uuid NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    organisation_id uuid NOT NULL REFERENCES organisations(id) ON DELETE CASCADE,
    enabled boolean NOT NULL DEFAULT false,
    -- NULL: the organisation's language, following it if it changes
    language text CHECK (language ~ '^[a-z]{2}$'),
    -- Claims ingested before this have been checked. Moves to each run's cutoff once its
    -- e-mail is sent; reset to now when the alert is switched on or its language changes.
    checked_until TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (user_id, organisation_id)
);

-- Each narrative is reported once per person and language
CREATE TABLE arrival_alert_reports (
    user_id uuid NOT NULL,
    organisation_id uuid NOT NULL,
    language text NOT NULL,
    narrative_id uuid NOT NULL,
    video_id uuid,
    claim_id uuid,
    reported_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (user_id, organisation_id, language, narrative_id),
    FOREIGN KEY (user_id, organisation_id) REFERENCES arrival_alerts (user_id, organisation_id) ON DELETE CASCADE
);
CREATE INDEX arrival_alert_reports_reported_idx ON arrival_alert_reports (user_id, organisation_id, reported_at DESC);

COMMIT;
