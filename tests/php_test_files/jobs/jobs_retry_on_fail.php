<?php

ini_set("display_errors", "stderr");
require dirname(__DIR__) . "/vendor/autoload.php";

$consumer = new Spiral\RoadRunner\Jobs\Consumer();
$markerDir = getenv("RR_KAFKA_RETRY_MARKER_DIR") ?: sys_get_temp_dir();

while ($task = $consumer->waitTask()) {
    try {
        $payload = $task->getPayload();

        if (str_starts_with($payload, "crash-once:")) {
            $marker = rtrim($markerDir, "/\\") . "/rr_kafka_retry_" . preg_replace('/[^a-zA-Z0-9._-]/', "_", $payload);
            if (!file_exists($marker)) {
                file_put_contents($marker, "1");
                exit(1);
            }
            $task->ack();
            continue;
        }

        if (str_starts_with($payload, "poison:")) {
            exit(1);
        }

        if (str_starts_with($payload, "nack-drop:")) {
            $task->nack("drop", false);
            continue;
        }

        $task->ack();
    } catch (\Throwable $e) {
        $task->nack((string)$e, false);
    }
}
