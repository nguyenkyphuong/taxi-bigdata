def run_benchmark_command(
    command,
    environment,
    logfile,
    monitor,
    application_name,
    timeout=600
):

    assert not active_yarn_apps()

    expected_type = (
        "SPARK"
        if "spark-submit" in str(command[0])
        else "MAPREDUCE"
    )

    # Record existing applications to prevent
    # accidental binding to a previous trial.

    response = get_local_json(
        RM_HTTP + "/ws/v1/cluster/apps"
    )

    existing_apps = (
        (response.get("apps") or {}).get("app")
        or []
    )

    existing_ids = {
        app["id"] for app in existing_apps
    }

    application_id = None
    process = None
    registration_404_count = 0

    deadline = time.monotonic() + timeout

    def discover_application():

        nonlocal application_id
        nonlocal registration_404_count

        if not logfile.exists():
            return None

        content = logfile.read_text(
            errors="replace"
        )

        candidates = set(re.findall(
            r"application_\d+_\d+",
            content
        ))

        candidates -= existing_ids

        if len(candidates) > 1:
            raise RuntimeError(
                f"Ambiguous new application IDs: {candidates}"
            )

        if not candidates:
            return None

        candidate = next(iter(candidates))

        try:

            app = get_local_json(
                RM_HTTP
                + "/ws/v1/cluster/apps/"
                + candidate
            )["app"]

        except urllib.error.HTTPError as error:

            if error.code == 404:

                registration_404_count += 1
                return None

            raise

        assert app["id"] == candidate
        assert app["applicationType"] == expected_type

        if expected_type == "SPARK":

            assert app["name"] == application_name

        # MapReduce WordCount may override job name.
        # Identity comes from the owned process log.

        if application_id is None:

            application_id = candidate

            monitor.set_application_id(
                application_id
            )

            print(
                "YARN application registered:",
                application_id,
                flush=True
            )

            print(
                "Actual application name:",
                app["name"],
                flush=True
            )

        elif application_id != candidate:

            raise RuntimeError(
                "Application identity changed."
            )

        return app

    try:

        with logfile.open("x") as stream:

            process = subprocess.Popen(
                command,
                env=environment,
                stdout=stream,
                stderr=subprocess.STDOUT,
                start_new_session=True
            )

            while process.poll() is None:

                if time.monotonic() >= deadline:
                    raise TimeoutError(
                        "Benchmark application timeout."
                    )

                if application_id is None:
                    discover_application()

                time.sleep(0.25)

            if process.returncode != 0:
                raise RuntimeError(
                    f"Submit process exit code: "
                    f"{process.returncode}"
                )

        # Confirm that the submitted application
        # became visible in YARN.

        registration_deadline = min(
            deadline,
            time.monotonic() + 30
        )

        while (
            application_id is None
            and time.monotonic() < registration_deadline
        ):

            discover_application()

            if application_id is None:
                time.sleep(0.5)

        if application_id is None:

            raise RuntimeError(
                "Application identity not confirmed."
            )

        completion_deadline = min(
            deadline,
            time.monotonic() + 60
        )

        while time.monotonic() < completion_deadline:

            try:

                app = get_local_json(
                    RM_HTTP
                    + "/ws/v1/cluster/apps/"
                    + application_id
                )["app"]

            except urllib.error.HTTPError as error:

                if error.code == 404:
                    time.sleep(0.5)
                    continue

                raise

            assert app["id"] == application_id

            assert app["applicationType"] == (
                expected_type
            )

            if app["state"] == "FINISHED":

                assert app["finalStatus"] == "SUCCEEDED"

                return {
                    "application_id": application_id,
                    "application_name": app["name"],
                    "application_type": expected_type,
                    "yarn_state": app["state"],
                    "yarn_final_status": app["finalStatus"],
                    "yarn_elapsed_ms": app.get("elapsedTime"),
                    "yarn_memory_seconds": app.get(
                        "memorySeconds"
                    ),
                    "yarn_vcore_seconds": app.get(
                        "vcoreSeconds"
                    ),
                    "registration_404_count":
                        registration_404_count,
                    "log_path": str(logfile)
                }

            if app["state"] in {"FAILED", "KILLED"}:

                raise RuntimeError(str(app))

            time.sleep(0.5)

        raise TimeoutError(
            "YARN terminal status not confirmed."
        )

    except BaseException as error:

        print(
            "Supervisor error:",
            repr(error)
        )

        if (
            process is not None
            and process.poll() is None
        ):

            try:

                os.killpg(
                    process.pid,
                    signal.SIGTERM
                )

                try:

                    process.wait(timeout=15)

                except subprocess.TimeoutExpired:

                    os.killpg(
                        process.pid,
                        signal.SIGKILL
                    )

                    process.wait(timeout=10)

            except ProcessLookupError:
                pass

        # Never kill an unidentified YARN application.

        if application_id is not None:

            try:

                app = get_local_json(
                    RM_HTTP
                    + "/ws/v1/cluster/apps/"
                    + application_id
                )["app"]

                assert app["id"] == application_id

                assert application_id not in existing_ids

                assert app["applicationType"] == (
                    expected_type
                )

                if app["state"] not in {
                    "FINISHED",
                    "FAILED",
                    "KILLED"
                }:

                    run_cluster_command(
                        "yarn",
                        "application",
                        "-kill",
                        application_id
                    )

            except Exception as cleanup_error:

                print(
                    "Cleanup requires inspection:",
                    repr(cleanup_error)
                )

        if logfile.exists():

            print(
                logfile.read_text(
                    errors="replace"
                )[-10000:]
            )

        print("Active YARN apps:", active_yarn_apps())

        raise
