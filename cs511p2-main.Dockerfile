####################################################################################
# DO NOT MODIFY THE BELOW ##########################################################

FROM cs511p2-common

# DO NOT MODIFY THE ABOVE ##########################################################
####################################################################################

# The search database of Part 2 runs on main only, so only this image carries it.
# SQLite is embedded: the Python sqlite3 module (part of python3 on jammy) is the
# database engine, and the sqlite3 shell is installed for inspecting the file.
# This layer sits above the cached Hadoop/Spark layers of cs511p2-common and
# below the setup script, so editing the scripts does not reinstall it.
RUN apt-get update && \
    apt-get install --yes --no-install-recommends sqlite3 && \
    rm -rf /var/lib/apt/lists/* && \
    python3 -c "import sqlite3; print('SQLite', sqlite3.sqlite_version)"

COPY ./setup-main.sh ./setup-main.sh
RUN /bin/bash setup-main.sh

COPY ./start-main.sh ./start-main.sh
CMD ["/bin/bash", "start-main.sh"]
