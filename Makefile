.PHONY: proto
proto:
	protoc --go_out=. --go_opt=paths=source_relative \
		--go-grpc_out=. --go-grpc_opt=paths=source_relative \
		kv/raft1/raft.proto kv/kvraft1/kv.proto

# Python gRPC stubs for kv.proto, consumed by data-compression's Airflow
# KV client (data-compression/ml_compression/airflow/.../kvclient). Generated
# here, next to the .proto source, since data-compression is a separate repo
# and shouldn't own kv.proto's build logic.
#
# KV_PYTHON_OUT_REL is relative to data-compression/ (the uv project root
# the codegen runs from); KV_PYTHON_OUT is the same path relative to here,
# used for the mkdir/rm/sed steps that run from the repo root.
KV_PYTHON_OUT_REL = ml_compression/airflow/src/airflow_pipeline/kvclient/gen
KV_PYTHON_OUT = data-compression/$(KV_PYTHON_OUT_REL)

.PHONY: proto-py
proto-py:
	mkdir -p $(KV_PYTHON_OUT)
	rm -f $(KV_PYTHON_OUT)/*.py $(KV_PYTHON_OUT)/*.pyi
	cd data-compression && uv run --with grpcio-tools==1.80.0 python -m grpc_tools.protoc \
		--proto_path=../kv/kvraft1 \
		--python_out=$(KV_PYTHON_OUT_REL) \
		--grpc_python_out=$(KV_PYTHON_OUT_REL) \
		--pyi_out=$(KV_PYTHON_OUT_REL) \
		../kv/kvraft1/kv.proto
	sed -i.bak 's/^import kv_pb2 as kv__pb2$$/from . import kv_pb2 as kv__pb2/' \
		$(KV_PYTHON_OUT)/kv_pb2_grpc.py
	rm -f $(KV_PYTHON_OUT)/kv_pb2_grpc.py.bak
