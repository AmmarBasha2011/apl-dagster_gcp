"""مولّد تلقائياً — مكتبة dagster_gcp لـ APL.

مكتبة dagster_gcp للغة APL.

كل الأسماء وُلّدت آلياً من معرّفات الحزمة الحقيقية dagster_gcp، وتُرجم كل اسم إلى مسار
Python كامل. كل عنصر يشير إلى كائن Python حقيقي في الحزمة.
"""

import re

DAGSTER_GCP_FUNCS = {
    "داجستير_جكب_بيبيس_كلينتس_داتابروك_جوب_بيبيس_داتابروك_جوب_كلينت": "dagster_gcp.pipes.clients.dataproc_job.PipesDataprocJobClient",
    "داجستير_جكب_بيبيس_كلينتس_داتابروك_جوب_بيبيس_داتابروك_جوب_كلينت_شغّل": "dagster_gcp.pipes.clients.dataproc_job.PipesDataprocJobClient.run",
    "داجستير_جكب_بيبيس_كلينتس_داتابروك_جوب_سوبميت_جوب_بارامس": "dagster_gcp.pipes.clients.dataproc_job.SubmitJobParams",
    "داجستير_جكب_بيبيس_كونتيكست_ينجيكتورس_بيبيس_GCS_كونتيكست_ينجيكتور": "dagster_gcp.pipes.context_injectors.PipesGCSContextInjector",
    "داجستير_جكب_بيبيس_كونتيكست_ينجيكتورس_بيبيس_GCS_كونتيكست_ينجيكتور_نو_ميساجيس_ديبوج_نص": "dagster_gcp.pipes.context_injectors.PipesGCSContextInjector.no_messages_debug_text",
    "داجستير_جكب_بيبيس_كونتيكست_ينجيكتورس_بيبيس_GCS_كونتيكست_ينجيكتور_ينجيكت_كونتيكست": "dagster_gcp.pipes.context_injectors.PipesGCSContextInjector.inject_context",
    "داجستير_جكب_بيبيس_ميساج_ريديرس_افتراضي_سجل_ديكود_فن": "dagster_gcp.pipes.message_readers.default_log_decode_fn",
    "داجستير_جكب_بيبيس_ميساج_ريديرس_بيبيس_GCS_سجل_ريدير": "dagster_gcp.pipes.message_readers.PipesGCSLogReader",
    "داجستير_جكب_بيبيس_ميساج_ريديرس_بيبيس_GCS_سجل_ريدير_تارجيت_هل_ريدابل": "dagster_gcp.pipes.message_readers.PipesGCSLogReader.target_is_readable",
    "داجستير_جكب_بيبيس_ميساج_ريديرس_بيبيس_GCS_سجل_ريدير_دونلود_سجل_مقطع": "dagster_gcp.pipes.message_readers.PipesGCSLogReader.download_log_chunk",
    "داجستير_جكب_بيبيس_ميساج_ريديرس_بيبيس_GCS_ميساج_ريدير": "dagster_gcp.pipes.message_readers.PipesGCSMessageReader",
    "داجستير_جكب_بيبيس_ميساج_ريديرس_بيبيس_GCS_ميساج_ريدير_جلب_بارامس": "dagster_gcp.pipes.message_readers.PipesGCSMessageReader.get_params",
    "داجستير_جكب_بيبيس_ميساج_ريديرس_بيبيس_GCS_ميساج_ريدير_دونلود_ميساجيس_مقطع": "dagster_gcp.pipes.message_readers.PipesGCSMessageReader.download_messages_chunk",
    "داجستير_جكب_بيبيس_ميساج_ريديرس_بيبيس_GCS_ميساج_ريدير_ميساجيس_ار_ريدابل": "dagster_gcp.pipes.message_readers.PipesGCSMessageReader.messages_are_readable",
    "داجستير_جكب_بيبيس_ميساج_ريديرس_بيبيس_GCS_ميساج_ريدير_نو_ميساجيس_ديبوج_نص": "dagster_gcp.pipes.message_readers.PipesGCSMessageReader.no_messages_debug_text",
    "داجستير_جكب_بيبيس_ميساج_ريديرس_جزيب_سجل_ديكود_فن": "dagster_gcp.pipes.message_readers.gzip_log_decode_fn",
    "داجستير_جكب_بيجكويري_أنواع_بيج_كويري_حمّل_ساورك": "dagster_gcp.bigquery.types.BigQueryLoadSource",
    "داجستير_جكب_بيجكويري_أنواع_بيج_كويري_خطأ": "dagster_gcp.bigquery.types.BigQueryError",
    "داجستير_جكب_بيجكويري_ريساورسيس_بيج_كويري_ريساورك": "dagster_gcp.bigquery.resources.BigQueryResource",
    "داجستير_جكب_بيجكويري_ريساورسيس_بيج_كويري_ريساورك_جلب_كلينت": "dagster_gcp.bigquery.resources.BigQueryResource.get_client",
    "داجستير_جكب_بيجكويري_ريساورسيس_بيج_كويري_ريساورك_جلب_وبجيكت_إلى_ضبط_عند_يكسيكوتيون_كونتيكست": "dagster_gcp.bigquery.resources.BigQueryResource.get_object_to_set_on_execution_context",
    "داجستير_جكب_بيجكويري_ريساورسيس_فيتش_آخر_وبداتيد_تيميستامبس": "dagster_gcp.bigquery.resources.fetch_last_updated_timestamps",
    "داجستير_جكب_بيجكويري_كونفيجس_ديفين_بيجكويري_إنشاء_داتاسيت_إعداد": "dagster_gcp.bigquery.configs.define_bigquery_create_dataset_config",
    "داجستير_جكب_بيجكويري_كونفيجس_ديفين_بيجكويري_احذف_داتاسيت_إعداد": "dagster_gcp.bigquery.configs.define_bigquery_delete_dataset_config",
    "داجستير_جكب_بيجكويري_كونفيجس_ديفين_بيجكويري_حمّل_إعداد": "dagster_gcp.bigquery.configs.define_bigquery_load_config",
    "داجستير_جكب_بيجكويري_كونفيجس_ديفين_بيجكويري_كويري_إعداد": "dagster_gcp.bigquery.configs.define_bigquery_query_config",
    "داجستير_جكب_بيجكويري_وبس_بق_وب_فور_كويريس": "dagster_gcp.bigquery.ops.bq_op_for_queries",
    "داجستير_جكب_بيجكويري_وتيلس_سيتوب_جكب_كريدس": "dagster_gcp.bigquery.utils.setup_gcp_creds",
    "داجستير_جكب_بيجكويري_يو_ماناجير_بويلد_بيجكويري_يو_ماناجير": "dagster_gcp.bigquery.io_manager.build_bigquery_io_manager",
    "داجستير_جكب_بيجكويري_يو_ماناجير_بيج_كويري_IO_ماناجير": "dagster_gcp.bigquery.io_manager.BigQueryIOManager",
    "داجستير_جكب_بيجكويري_يو_ماناجير_بيج_كويري_IO_ماناجير_إنشاء_يو_ماناجير": "dagster_gcp.bigquery.io_manager.BigQueryIOManager.create_io_manager",
    "داجستير_جكب_بيجكويري_يو_ماناجير_بيج_كويري_IO_ماناجير_افتراضي_حمّل_نوع": "dagster_gcp.bigquery.io_manager.BigQueryIOManager.default_load_type",
    "داجستير_جكب_بيجكويري_يو_ماناجير_بيج_كويري_IO_ماناجير_نوع_هاندليرس": "dagster_gcp.bigquery.io_manager.BigQueryIOManager.type_handlers",
    "داجستير_جكب_بيجكويري_يو_ماناجير_بيج_كويري_IO_ماناجير_يلد_فور_يكسيكوتيون": "dagster_gcp.bigquery.io_manager.BigQueryIOManager.yield_for_execution",
    "داجستير_جكب_بيجكويري_يو_ماناجير_بيج_كويري_اكتب_نمط": "dagster_gcp.bigquery.io_manager.BigQueryWriteMode",
    "داجستير_جكب_بيجكويري_يو_ماناجير_بيج_كويري_كلينت": "dagster_gcp.bigquery.io_manager.BigQueryClient",
    "داجستير_جكب_بيجكويري_يو_ماناجير_بيج_كويري_كلينت_احذف_تابل_شريحة": "dagster_gcp.bigquery.io_manager.BigQueryClient.delete_table_slice",
    "داجستير_جكب_بيجكويري_يو_ماناجير_بيج_كويري_كلينت_جلب_سيليكت_ستاتيمينت": "dagster_gcp.bigquery.io_manager.BigQueryClient.get_select_statement",
    "داجستير_جكب_بيجكويري_يو_ماناجير_بيج_كويري_كلينت_كونيكت": "dagster_gcp.bigquery.io_manager.BigQueryClient.connect",
    "داجستير_جكب_بيجكويري_يو_ماناجير_بيج_كويري_كلينت_ينسور_ستشيما_يكسيستس": "dagster_gcp.bigquery.io_manager.BigQueryClient.ensure_schema_exists",
    "داجستير_جكب_جكس_جكس_فاك_ريساورك_فاك_GCS_بلوب": "dagster_gcp.gcs.gcs_fake_resource.FakeGCSBlob",
    "داجستير_جكب_جكس_جكس_فاك_ريساورك_فاك_GCS_بلوب_احذف": "dagster_gcp.gcs.gcs_fake_resource.FakeGCSBlob.delete",
    "داجستير_جكب_جكس_جكس_فاك_ريساورك_فاك_GCS_بلوب_دونلود_اس_بايتات": "dagster_gcp.gcs.gcs_fake_resource.FakeGCSBlob.download_as_bytes",
    "داجستير_جكب_جكس_جكس_فاك_ريساورك_فاك_GCS_بلوب_وبلود_فروم_نص": "dagster_gcp.gcs.gcs_fake_resource.FakeGCSBlob.upload_from_string",
    "داجستير_جكب_جكس_جكس_فاك_ريساورك_فاك_GCS_بلوب_يكسيستس": "dagster_gcp.gcs.gcs_fake_resource.FakeGCSBlob.exists",
    "داجستير_جكب_جكس_جكس_فاك_ريساورك_فاك_GCS_بوكيت": "dagster_gcp.gcs.gcs_fake_resource.FakeGCSBucket",
    "داجستير_جكب_جكس_جكس_فاك_ريساورك_فاك_GCS_بوكيت_بلوب": "dagster_gcp.gcs.gcs_fake_resource.FakeGCSBucket.blob",
    "داجستير_جكب_جكس_جكس_فاك_ريساورك_فاك_GCS_بوكيت_يكسيستس": "dagster_gcp.gcs.gcs_fake_resource.FakeGCSBucket.exists",
    "داجستير_جكب_جكس_جكس_فاك_ريساورك_فاك_GCS_كلينت": "dagster_gcp.gcs.gcs_fake_resource.FakeGCSClient",
    "داجستير_جكب_جكس_جكس_فاك_ريساورك_فاك_GCS_كلينت_بوكيت": "dagster_gcp.gcs.gcs_fake_resource.FakeGCSClient.bucket",
    "داجستير_جكب_جكس_جكس_فاك_ريساورك_فاك_GCS_كلينت_جلب_كل_بلوب_باثس": "dagster_gcp.gcs.gcs_fake_resource.FakeGCSClient.get_all_blob_paths",
    "داجستير_جكب_جكس_جكس_فاك_ريساورك_فاك_GCS_كلينت_قائمة_بلوبس": "dagster_gcp.gcs.gcs_fake_resource.FakeGCSClient.list_blobs",
    "داجستير_جكب_جكس_جكس_فاك_ريساورك_فاك_GCS_كلينت_قائمة_بوكيتس": "dagster_gcp.gcs.gcs_fake_resource.FakeGCSClient.list_buckets",
    "داجستير_جكب_جكس_جكس_فاك_ريساورك_فاك_كونفيجورابل_GCS_كلينت": "dagster_gcp.gcs.gcs_fake_resource.FakeConfigurableGCSClient",
    "داجستير_جكب_جكس_جكس_فاك_ريساورك_فاك_كونفيجورابل_GCS_كلينت_جلب_كلينت": "dagster_gcp.gcs.gcs_fake_resource.FakeConfigurableGCSClient.get_client",
    "داجستير_جكب_جكس_ريساورسيس_GCS_ريساورك": "dagster_gcp.gcs.resources.GCSResource",
    "داجستير_جكب_جكس_ريساورسيس_GCS_ريساورك_جلب_كلينت": "dagster_gcp.gcs.resources.GCSResource.get_client",
    "داجستير_جكب_جكس_ريساورسيس_GCS_ريساورك_جلب_وبجيكت_إلى_ضبط_عند_يكسيكوتيون_كونتيكست": "dagster_gcp.gcs.resources.GCSResource.get_object_to_set_on_execution_context",
    "داجستير_جكب_جكس_ريساورسيس_GCS_ملف_ماناجير_ريساورك": "dagster_gcp.gcs.resources.GCSFileManagerResource",
    "داجستير_جكب_جكس_ريساورسيس_GCS_ملف_ماناجير_ريساورك_جلب_كلينت": "dagster_gcp.gcs.resources.GCSFileManagerResource.get_client",
    "داجستير_جكب_جكس_ريساورسيس_GCS_ملف_ماناجير_ريساورك_جلب_وبجيكت_إلى_ضبط_عند_يكسيكوتيون_كونتيكست": "dagster_gcp.gcs.resources.GCSFileManagerResource.get_object_to_set_on_execution_context",
    "داجستير_جكب_جكس_سينسور_جلب_جكس_مفاتيح": "dagster_gcp.gcs.sensor.get_gcs_keys",
    "داجستير_جكب_جكس_كومبوت_سجل_ماناجير_GCS_كومبوت_سجل_ماناجير": "dagster_gcp.gcs.compute_log_manager.GCSComputeLogManager",
    "داجستير_جكب_جكس_كومبوت_سجل_ماناجير_GCS_كومبوت_سجل_ماناجير_إعداد_نوع": "dagster_gcp.gcs.compute_log_manager.GCSComputeLogManager.config_type",
    "داجستير_جكب_جكس_كومبوت_سجل_ماناجير_GCS_كومبوت_سجل_ماناجير_احذف_لوجس": "dagster_gcp.gcs.compute_log_manager.GCSComputeLogManager.delete_logs",
    "داجستير_جكب_جكس_كومبوت_سجل_ماناجير_GCS_كومبوت_سجل_ماناجير_جلب_سجل_مفاتيح_فور_سجل_مفتاح_بريفيكس": "dagster_gcp.gcs.compute_log_manager.GCSComputeLogManager.get_log_keys_for_log_key_prefix",
    "داجستير_جكب_جكس_كومبوت_سجل_ماناجير_GCS_كومبوت_سجل_ماناجير_دونلود_فروم_كلاود_ستوراج": "dagster_gcp.gcs.compute_log_manager.GCSComputeLogManager.download_from_cloud_storage",
    "داجستير_جكب_جكس_كومبوت_سجل_ماناجير_GCS_كومبوت_سجل_ماناجير_دونلود_ورل_فور_نوع": "dagster_gcp.gcs.compute_log_manager.GCSComputeLogManager.download_url_for_type",
    "داجستير_جكب_جكس_كومبوت_سجل_ماناجير_GCS_كومبوت_سجل_ماناجير_ديسبلي_مسار_فور_نوع": "dagster_gcp.gcs.compute_log_manager.GCSComputeLogManager.display_path_for_type",
    "داجستير_جكب_جكس_كومبوت_سجل_ماناجير_GCS_كومبوت_سجل_ماناجير_ديسبوس": "dagster_gcp.gcs.compute_log_manager.GCSComputeLogManager.dispose",
    "داجستير_جكب_جكس_كومبوت_سجل_ماناجير_GCS_كومبوت_سجل_ماناجير_عند_سوبسكريب": "dagster_gcp.gcs.compute_log_manager.GCSComputeLogManager.on_subscribe",
    "داجستير_جكب_جكس_كومبوت_سجل_ماناجير_GCS_كومبوت_سجل_ماناجير_عند_ونسوبسكريب": "dagster_gcp.gcs.compute_log_manager.GCSComputeLogManager.on_unsubscribe",
    "داجستير_جكب_جكس_كومبوت_سجل_ماناجير_GCS_كومبوت_سجل_ماناجير_فروم_إعداد_قيمة": "dagster_gcp.gcs.compute_log_manager.GCSComputeLogManager.from_config_value",
    "داجستير_جكب_جكس_كومبوت_سجل_ماناجير_GCS_كومبوت_سجل_ماناجير_كابتور_لوجس": "dagster_gcp.gcs.compute_log_manager.GCSComputeLogManager.capture_logs",
    "داجستير_جكب_جكس_كومبوت_سجل_ماناجير_GCS_كومبوت_سجل_ماناجير_كلاود_ستوراج_يملك_لوجس": "dagster_gcp.gcs.compute_log_manager.GCSComputeLogManager.cloud_storage_has_logs",
    "داجستير_جكب_جكس_ملف_ماناجير_GCS_ملف_ماناجير": "dagster_gcp.gcs.file_manager.GCSFileManager",
    "داجستير_جكب_جكس_ملف_ماناجير_GCS_ملف_ماناجير_احذف_لوكال_تيمب": "dagster_gcp.gcs.file_manager.GCSFileManager.delete_local_temp",
    "داجستير_جكب_جكس_ملف_ماناجير_GCS_ملف_ماناجير_اقرأ": "dagster_gcp.gcs.file_manager.GCSFileManager.read",
    "داجستير_جكب_جكس_ملف_ماناجير_GCS_ملف_ماناجير_اقرأ_بيانات": "dagster_gcp.gcs.file_manager.GCSFileManager.read_data",
    "داجستير_جكب_جكس_ملف_ماناجير_GCS_ملف_ماناجير_اكتب": "dagster_gcp.gcs.file_manager.GCSFileManager.write",
    "داجستير_جكب_جكس_ملف_ماناجير_GCS_ملف_ماناجير_اكتب_بيانات": "dagster_gcp.gcs.file_manager.GCSFileManager.write_data",
    "داجستير_جكب_جكس_ملف_ماناجير_GCS_ملف_ماناجير_انسخ_هاندل_إلى_لوكال_تيمب": "dagster_gcp.gcs.file_manager.GCSFileManager.copy_handle_to_local_temp",
    "داجستير_جكب_جكس_ملف_ماناجير_GCS_ملف_ماناجير_جلب_فول_مفتاح": "dagster_gcp.gcs.file_manager.GCSFileManager.get_full_key",
    "داجستير_جكب_جكس_ملف_ماناجير_GCS_ملف_هاندل": "dagster_gcp.gcs.file_manager.GCSFileHandle",
    "داجستير_جكب_جكس_يو_ماناجير_GCS_بيكل_IO_ماناجير": "dagster_gcp.gcs.io_manager.GCSPickleIOManager",
    "داجستير_جكب_جكس_يو_ماناجير_GCS_بيكل_IO_ماناجير_حمّل_ينبوت": "dagster_gcp.gcs.io_manager.GCSPickleIOManager.load_input",
    "داجستير_جكب_جكس_يو_ماناجير_GCS_بيكل_IO_ماناجير_هاندل_اوتبوت": "dagster_gcp.gcs.io_manager.GCSPickleIOManager.handle_output",
    "داجستير_جكب_جكس_يو_ماناجير_بيكليد_وبجيكت_GCSIO_ماناجير": "dagster_gcp.gcs.io_manager.PickledObjectGCSIOManager",
    "داجستير_جكب_جكس_يو_ماناجير_بيكليد_وبجيكت_GCSIO_ماناجير_جلب_لودينج_ينبوت_سجل_ميساج": "dagster_gcp.gcs.io_manager.PickledObjectGCSIOManager.get_loading_input_log_message",
    "داجستير_جكب_جكس_يو_ماناجير_بيكليد_وبجيكت_GCSIO_ماناجير_جلب_وب_اوتبوت_ريلاتيف_مسار": "dagster_gcp.gcs.io_manager.PickledObjectGCSIOManager.get_op_output_relative_path",
    "داجستير_جكب_جكس_يو_ماناجير_بيكليد_وبجيكت_GCSIO_ماناجير_جلب_وريتينج_اوتبوت_سجل_ميساج": "dagster_gcp.gcs.io_manager.PickledObjectGCSIOManager.get_writing_output_log_message",
    "داجستير_جكب_جكس_يو_ماناجير_بيكليد_وبجيكت_GCSIO_ماناجير_حمّل_فروم_مسار": "dagster_gcp.gcs.io_manager.PickledObjectGCSIOManager.load_from_path",
    "داجستير_جكب_جكس_يو_ماناجير_بيكليد_وبجيكت_GCSIO_ماناجير_فرّغ_إلى_مسار": "dagster_gcp.gcs.io_manager.PickledObjectGCSIOManager.dump_to_path",
    "داجستير_جكب_جكس_يو_ماناجير_بيكليد_وبجيكت_GCSIO_ماناجير_ماك_ديريكتوري": "dagster_gcp.gcs.io_manager.PickledObjectGCSIOManager.make_directory",
    "داجستير_جكب_جكس_يو_ماناجير_بيكليد_وبجيكت_GCSIO_ماناجير_مسار_يكسيستس": "dagster_gcp.gcs.io_manager.PickledObjectGCSIOManager.path_exists",
    "داجستير_جكب_جكس_يو_ماناجير_بيكليد_وبجيكت_GCSIO_ماناجير_ونلينك": "dagster_gcp.gcs.io_manager.PickledObjectGCSIOManager.unlink",
    "داجستير_جكب_جكس_يو_ماناجير_كونفيجورابل_بيكليد_وبجيكت_GCSIO_ماناجير": "dagster_gcp.gcs.io_manager.ConfigurablePickledObjectGCSIOManager",
    "داجستير_جكب_داتابروك_أنواع_داتابروك_خطأ": "dagster_gcp.dataproc.types.DataprocError",
    "داجستير_جكب_داتابروك_ريساورسيس_داتابروك_ريساورك": "dagster_gcp.dataproc.resources.DataprocResource",
    "داجستير_جكب_داتابروك_ريساورسيس_داتابروك_ريساورك_جلب_كلينت": "dagster_gcp.dataproc.resources.DataprocResource.get_client",
    "داجستير_جكب_داتابروك_ريساورسيس_داتابروك_ريساورك_جلب_وبجيكت_إلى_ضبط_عند_يكسيكوتيون_كونتيكست": "dagster_gcp.dataproc.resources.DataprocResource.get_object_to_set_on_execution_context",
    "داجستير_جكب_داتابروك_ريساورسيس_داتابروك_كلينت": "dagster_gcp.dataproc.resources.DataprocClient",
    "داجستير_جكب_داتابروك_ريساورسيس_داتابروك_كلينت_إنشاء_كلوستير": "dagster_gcp.dataproc.resources.DataprocClient.create_cluster",
    "داجستير_جكب_داتابروك_ريساورسيس_داتابروك_كلينت_احذف_كلوستير": "dagster_gcp.dataproc.resources.DataprocClient.delete_cluster",
    "داجستير_جكب_داتابروك_ريساورسيس_داتابروك_كلينت_انتظار_فور_جوب": "dagster_gcp.dataproc.resources.DataprocClient.wait_for_job",
    "داجستير_جكب_داتابروك_ريساورسيس_داتابروك_كلينت_جلب_جوب": "dagster_gcp.dataproc.resources.DataprocClient.get_job",
    "داجستير_جكب_داتابروك_ريساورسيس_داتابروك_كلينت_جلب_كلوستير": "dagster_gcp.dataproc.resources.DataprocClient.get_cluster",
    "داجستير_جكب_داتابروك_ريساورسيس_داتابروك_كلينت_سوبميت_جوب": "dagster_gcp.dataproc.resources.DataprocClient.submit_job",
    "داجستير_جكب_داتابروك_ريساورسيس_داتابروك_كلينت_كلوستير_كونتيكست_ماناجير": "dagster_gcp.dataproc.resources.DataprocClient.cluster_context_manager",
    "داجستير_جكب_داتابروك_كونفيجس_داتابروك_جوب_ديفين_داتابروك_جوب_إعداد": "dagster_gcp.dataproc.configs_dataproc_job.define_dataproc_job_config",
    "داجستير_جكب_داتابروك_كونفيجس_داتابروك_كلوستير_ديفين_داتابروك_كلوستير_إعداد": "dagster_gcp.dataproc.configs_dataproc_cluster.define_dataproc_cluster_config",
    "داجستير_جكب_داتابروك_كونفيجس_ديفين_داتابروك_إنشاء_كلوستير_إعداد": "dagster_gcp.dataproc.configs.define_dataproc_create_cluster_config",
    "داجستير_جكب_داتابروك_كونفيجس_ديفين_داتابروك_سوبميت_جوب_إعداد": "dagster_gcp.dataproc.configs.define_dataproc_submit_job_config",
    "داجستير_جكب_داتابروك_وبس_داتابروك_وب_إعداد": "dagster_gcp.dataproc.ops.DataprocOpConfig",
    "داجستير_جكب_كومبونينتس_بيجكويري_بيج_كويري_ريساورك_كومبونينت": "dagster_gcp.components.bigquery.BigQueryResourceComponent",
    "داجستير_جكب_كومبونينتس_بيجكويري_بيج_كويري_ريساورك_كومبونينت_بويلد_ديفس": "dagster_gcp.components.bigquery.BigQueryResourceComponent.build_defs",
    "داجستير_جكب_كومبونينتس_جكس_GCS_ريساورك_كومبونينت": "dagster_gcp.components.gcs.GCSResourceComponent",
    "داجستير_جكب_كومبونينتس_جكس_GCS_ريساورك_كومبونينت_بويلد_ديفس": "dagster_gcp.components.gcs.GCSResourceComponent.build_defs",
    "داجستير_جكب_كومبونينتس_جكس_GCS_ملف_ماناجير_ريساورك_كومبونينت": "dagster_gcp.components.gcs.GCSFileManagerResourceComponent",
    "داجستير_جكب_كومبونينتس_جكس_GCS_ملف_ماناجير_ريساورك_كومبونينت_بويلد_ديفس": "dagster_gcp.components.gcs.GCSFileManagerResourceComponent.build_defs",
    "داجستير_جكب_كومبونينتس_داتابروك_داتابروك_ريساورك_كومبونينت": "dagster_gcp.components.dataproc.DataprocResourceComponent",
    "داجستير_جكب_كومبونينتس_داتابروك_داتابروك_ريساورك_كومبونينت_بويلد_ديفس": "dagster_gcp.components.dataproc.DataprocResourceComponent.build_defs",
}

DAGSTER_GCP_CONSTS = {
    "داجستير_جكب_بيبيس_كلينتس_داتابروك_جوب_بيبيس_داتابروك_جوب_كلينت_سيرفيك_NAME": "dagster_gcp.pipes.clients.dataproc_job.PipesDataprocJobClient.SERVICE_NAME",
    "داجستير_جكب_بيبيس_كلينتس_داتابروك_جوب_داتابروك_لابيلس_باتيرن": "dagster_gcp.pipes.clients.dataproc_job.DATAPROC_LABELS_PATTERN",
    "داجستير_جكب_بيبيس_كلينتس_داتابروك_جوب_سيرفيك_NAME": "dagster_gcp.pipes.clients.dataproc_job.SERVICE_NAME",
    "داجستير_جكب_بيجكويري_أنواع_RE_DS_TABLE": "dagster_gcp.bigquery.types.RE_DS_TABLE",
    "داجستير_جكب_بيجكويري_أنواع_RE_بروجيكت": "dagster_gcp.bigquery.types.RE_PROJECT",
    "داجستير_جكب_بيجكويري_أنواع_RE_قسّم_سوفيكس": "dagster_gcp.bigquery.types.RE_PARTITION_SUFFIX",
    "داجستير_جكب_بيجكويري_وبس_كومبوت_KIND_TAG": "dagster_gcp.bigquery.ops.COMPUTE_KIND_TAG",
    "داجستير_جكب_بيجكويري_يو_ماناجير_بيج_كويري_اكتب_نمط_ألحق": "dagster_gcp.bigquery.io_manager.BigQueryWriteMode.APPEND",
    "داجستير_جكب_بيجكويري_يو_ماناجير_بيج_كويري_اكتب_نمط_ترونكات": "dagster_gcp.bigquery.io_manager.BigQueryWriteMode.TRUNCATE",
    "داجستير_جكب_بيجكويري_يو_ماناجير_بيج_كويري_اكتب_نمط_ريبلاك": "dagster_gcp.bigquery.io_manager.BigQueryWriteMode.REPLACE",
    "داجستير_جكب_بيجكويري_يو_ماناجير_بيجكويري_تاريخ_ووقت_فورمات": "dagster_gcp.bigquery.io_manager.BIGQUERY_DATETIME_FORMAT",
    "داجستير_جكب_جكس_سينسور_MAX_KEYS": "dagster_gcp.gcs.sensor.MAX_KEYS",
    "داجستير_جكب_جكس_يو_ماناجير_افتراضي_LEASE_دوراتيون": "dagster_gcp.gcs.io_manager.DEFAULT_LEASE_DURATION",
    "داجستير_جكب_جكس_يو_ماناجير_بيكل_بروتوكول": "dagster_gcp.gcs.io_manager.PICKLE_PROTOCOL",
    "داجستير_جكب_داتابروك_ريساورسيس_افتراضي_ITER_TIME_SEC": "dagster_gcp.dataproc.resources.DEFAULT_ITER_TIME_SEC",
    "داجستير_جكب_داتابروك_ريساورسيس_توينتي_دقائق": "dagster_gcp.dataproc.resources.TWENTY_MINUTES",
    "داجستير_جكب_داتابروك_وبس_توينتي_دقائق": "dagster_gcp.dataproc.ops.TWENTY_MINUTES",
}

IMPORT_MODULES = ['dagster_gcp', 'dagster_gcp.bigquery.configs', 'dagster_gcp.bigquery.io_manager', 'dagster_gcp.bigquery.ops', 'dagster_gcp.bigquery.resources', 'dagster_gcp.bigquery.types', 'dagster_gcp.bigquery.utils', 'dagster_gcp.components.bigquery', 'dagster_gcp.components.dataproc', 'dagster_gcp.components.gcs', 'dagster_gcp.dataproc.configs', 'dagster_gcp.dataproc.configs_dataproc_cluster', 'dagster_gcp.dataproc.configs_dataproc_job', 'dagster_gcp.dataproc.ops', 'dagster_gcp.dataproc.resources', 'dagster_gcp.dataproc.types', 'dagster_gcp.gcs.compute_log_manager', 'dagster_gcp.gcs.file_manager', 'dagster_gcp.gcs.gcs_fake_resource', 'dagster_gcp.gcs.io_manager', 'dagster_gcp.gcs.resources', 'dagster_gcp.gcs.sensor', 'dagster_gcp.pipes.clients.dataproc_job', 'dagster_gcp.pipes.context_injectors', 'dagster_gcp.pipes.message_readers']
IMPORT_CHECK = r"(?<![\w.])(?:dagster_gcp)\."
IMPORT_STATEMENT = "import " + ", ".join(IMPORT_MODULES)

DAGSTER_GCP_HELP = [
    "# dagster_gcp - مكتبة dagster_gcp للغة APL",
]

_DAGSTER_GCP_TOKEN = re.compile(
    r"(?P<dot>\.)?"
    r"(?P<word>(?!\d)[\w\u064B-\u065F\u0670]+)"
    r"(?P<open>\s*\()?"
)

USER_NAMES = set()


def _dagster_gcp_replace(match):
    dot = match.group("dot")
    word = match.group("word")
    open_paren = match.group("open")
    if word in USER_NAMES:
        return match.group(0)
    if dot:
        return match.group(0)
    if word in DAGSTER_GCP_CONSTS:
        return DAGSTER_GCP_CONSTS[word]
    if word in DAGSTER_GCP_FUNCS:
        return DAGSTER_GCP_FUNCS[word] + (open_paren or "")
    return match.group(0)


def DAGSTER_GCP_SUBSTITUTE(text):
    """يترجم كلمات المكتبة في نص واحد ويُرجع المترجم."""
    if not text:
        return text
    return _DAGSTER_GCP_TOKEN.sub(_dagster_gcp_replace, text)
