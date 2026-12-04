# StarRocks plugins for DataX

This fork of [DataX](https://github.com/alibaba/DataX) contains plugins for reading from and writing to StarRocks.

## Read from StarRocks

Run `./build.sh starrocksreader` to generate `starrocksreader.tar.gz`. The reader streams Arrow Flight SQL batches from StarRocks and sends rows to any standard DataX writer. See the [installation and job example](starrocksreader/doc/starrocksreader.md).

To preserve calendar dates, times of day, and historical timestamps over JDBC, deploy the matching DataX common library and JDBC writer. The standalone reader archive contains only the reader and its runtime dependencies.

## Write to StarRocks

1. Run `./build.sh` to gennerate the `starrockswriter.tar.gz`, then untar it into your own [DataX release](https://github.com/alibaba/DataX) directory(which will be `datax/plugin/writer/`).
2. Create a `job.json` to define the reader and writer. More details about the configurations, please refer to the [Documentations](https://docs.starrocks.com/en-us/main/loading/DataX-starrocks-writer).
3. Run `python datax/bin/datax.py --jvm="-Xms6G -Xmx6G" job.json` to start a job.
