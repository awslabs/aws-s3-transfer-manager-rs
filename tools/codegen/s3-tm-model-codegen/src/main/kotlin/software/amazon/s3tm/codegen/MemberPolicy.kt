/*
 * Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 * SPDX-License-Identifier: Apache-2.0
 */
package software.amazon.s3tm.codegen

import software.amazon.s3tm.codegen.customizations.RequestIdExt
import software.amazon.smithy.codegen.core.Symbol
import software.amazon.smithy.model.Model
import software.amazon.smithy.model.node.Node
import software.amazon.smithy.model.node.ObjectNode
import software.amazon.smithy.model.shapes.MemberShape
import software.amazon.smithy.model.shapes.ShapeId
import software.amazon.smithy.model.shapes.StructureShape
import software.amazon.smithy.model.traits.SensitiveTrait
import software.amazon.smithy.rust.codegen.core.rustlang.RustType
import software.amazon.smithy.rust.codegen.core.rustlang.RustWriter
import software.amazon.smithy.rust.codegen.core.rustlang.Writable
import software.amazon.smithy.rust.codegen.core.rustlang.asArgument
import software.amazon.smithy.rust.codegen.core.rustlang.asDeref
import software.amazon.smithy.rust.codegen.core.rustlang.asRef
import software.amazon.smithy.rust.codegen.core.rustlang.documentShape
import software.amazon.smithy.rust.codegen.core.rustlang.deprecatedShape
import software.amazon.smithy.rust.codegen.core.rustlang.docs
import software.amazon.smithy.rust.codegen.core.rustlang.isCopy
import software.amazon.smithy.rust.codegen.core.rustlang.isDeref
import software.amazon.smithy.rust.codegen.core.rustlang.render
import software.amazon.smithy.rust.codegen.core.rustlang.rust
import software.amazon.smithy.rust.codegen.core.rustlang.rustBlock
import software.amazon.smithy.rust.codegen.core.rustlang.stripOuter
import software.amazon.smithy.rust.codegen.core.rustlang.writable
import software.amazon.smithy.rust.codegen.core.smithy.RustSymbolProvider
import software.amazon.smithy.rust.codegen.core.smithy.RuntimeType
import software.amazon.smithy.rust.codegen.core.smithy.generators.BuilderCustomization
import software.amazon.smithy.rust.codegen.core.smithy.generators.BuilderSection
import software.amazon.smithy.rust.codegen.core.smithy.generators.StructureCustomization
import software.amazon.smithy.rust.codegen.core.smithy.generators.StructureSection
import software.amazon.smithy.rust.codegen.core.smithy.makeOptional
import software.amazon.smithy.rust.codegen.core.smithy.mapRustType
import software.amazon.smithy.rust.codegen.core.smithy.rustType

/** A single member policy supplies both structure and builder customizations. */
class MemberPolicy(private val source: Model, private val sourceSymbols: RustSymbolProvider) {
    data class RuntimeMapping(val type: RuntimeType, val clone: Boolean, val partialEq: Boolean)
    enum class Construction { OPTIONAL, DEFAULT, REQUIRED }
    data class Field(
        val name: String,
        val coreSymbol: Symbol,
        val construction: Construction = Construction.OPTIONAL,
        val runtime: RuntimeMapping? = null,
        val visibility: String = "pub",
        val sourceMember: MemberShape? = null,
        val documentation: String = "",
        val accessor: String = name,
        val builderVisibility: String? = null,
        val debug: Boolean = true,
    ) {
        val valueSymbol: Symbol
            get() = if (construction == Construction.OPTIONAL) coreSymbol.makeOptional() else coreSymbol
        val builderSymbol: Symbol get() = coreSymbol.makeOptional()
        val builderGetterSymbol: Symbol
            get() = builderSymbol.mapRustType { RustType.Reference(null, it) }
        val argument get() = coreSymbol.rustType().asArgument("input")
        val gated: Boolean get() = runtime != null
        val methodVisibility: String get() = builderVisibility ?: if (visibility == "pub") "pub" else "pub(crate)"

        data class Accessor(val symbol: Symbol, val expression: String)

        /** Follow StructureGenerator's borrowed/copy accessors, including flattened vectors. */
        val valueAccessor: Accessor
            get() {
                val type = valueSymbol.rustType()
                val flatten = type is RustType.Option && type.member is RustType.Vec
                val returnType = when {
                    flatten -> type.stripOuter<RustType.Option>().asDeref().asRef()
                    type.isCopy() -> type
                    type is RustType.Option && type.member.isDeref() -> type.asDeref()
                    type.isDeref() -> type.asDeref().asRef()
                    else -> type.asRef()
                }
                val value = when {
                    type.isCopy() -> "self.$name"
                    type is RustType.Option && type.member.isDeref() -> "self.$name.as_deref()"
                    type is RustType.Option -> "self.$name.as_ref()"
                    type.isDeref() -> "::std::ops::Deref::deref(&self.$name)"
                    else -> "&self.$name"
                }
                return Accessor(
                    valueSymbol.mapRustType { returnType },
                    value + if (flatten) ".unwrap_or_default()" else "",
                )
            }
    }

    private val inputStream = RuntimeMapping(TmRuntimeTypes.inputStream, clone = false, partialEq = false)
    private val readAhead = RuntimeMapping(TmRuntimeTypes.readAhead, clone = true, partialEq = true)
    private val checksum = RuntimeMapping(TmRuntimeTypes.checksumStrategy, clone = true, partialEq = false)
    private val failedUpload = RuntimeMapping(TmRuntimeTypes.failedMultipartUploadPolicy, clone = true, partialEq = false)
    private val metrics = RuntimeMapping(TmRuntimeTypes.transferMetrics, clone = true, partialEq = false)

    private fun runtime(name: String, mapping: RuntimeMapping, construction: Construction, documentation: String) =
        Field(name, mapping.type.toSymbol(), construction, mapping, documentation = documentation)

    private fun modeled(member: MemberShape, name: String, visibility: String = "pub"): Field {
        val symbol = sourceSymbols.toSymbol(member)
        require(symbol.rustType() is RustType.Option) {
            "Custom modeled member ${member.id} changed nullability; review its construction policy"
        }
        return Field(
            name, symbol.mapRustType { it.stripOuter<RustType.Option>() },
            visibility = visibility, sourceMember = member,
        )
    }

    private fun requestIds(shape: StructureShape): List<Field> = RequestIdExt.identifiers.map {
        modeled(shape.getMember(it.member).orElseThrow(), "_${it.accessor}", "")
            .copy(accessor = it.accessor)
    }

    val fields: Map<ShapeId, List<Field>> = buildMap {
        put(TmModelProjection.id("GetObjectRequest"), listOf(
            runtime("read_ahead", readAhead, Construction.OPTIONAL,
                "How far this download may prefetch ahead of the consumer. `None` uses the " +
                    "client default from [`Config`](crate::config::Config); `Some` overrides it for this request."),
            // Discovery owns SDK part numbers; the field, its getter, and its setters stay crate-private
            // because callers cannot select a part to download.
            modeled(
                source.expectShape(TmModelProjection.id("GetObjectRequest"), StructureShape::class.java)
                    .getMember("PartNumber").orElseThrow(),
                "part_number",
                "pub(crate)",
            ).copy(
                documentation = "Caller-selected part downloads are not supported. Transfer discovery manages request part numbers.",
            ),
        ))
        val put = source.expectShape(TmModelProjection.id("PutObjectRequest"), StructureShape::class.java)
        val body = put.getMember("Body").orElseThrow()
        put(put.id, listOf(
            runtime("body", inputStream, Construction.REQUIRED,
                "Required: building an upload without a body fails. To upload an empty object, pass an " +
                    "empty body such as [`InputStream::from_static(b\"\")`]"
                    + "(crate::io::InputStream::from_static).").copy(sourceMember = body),
            runtime("checksum_strategy", checksum, Construction.OPTIONAL, "The checksums the upload sends: algorithm, multipart checksum type and an optional expected value. "
                + "Without one, the upload uses [`ChecksumStrategy::default`](crate::types::ChecksumStrategy::default) "
                + "when the S3 client's request checksum calculation is `WhenSupported`."),
            modeled(put.getMember("BucketKeyEnabled").orElseThrow(), "append").copy(
                sourceMember = null,
                documentation = APPEND_DOCS,
            ),
            runtime("failed_multipart_upload_policy", failedUpload, Construction.OPTIONAL, "How to handle a failed multipart upload."),
            // S3 documents ContentLength as a hint; a transfer holds the body to it exactly.
            modeled(put.getMember("ContentLength").orElseThrow(), "content_length").copy(
                documentation =
                    "A transfer treats this as the exact size of the body. When set, the body must produce " +
                        "exactly this many bytes, and a mismatch fails the upload. A negative value, or one " +
                        "outside the body's [size hint](crate::io::InputStream::size_hint), fails when the " +
                        "upload is initiated. A [`PartStream`](crate::io::PartStream) body that runs past the " +
                        "value fails before the part that exceeds it is sent, and one that ends short of it " +
                        "fails before CompleteMultipartUpload is sent.",
            ),
        ) + put.members().mapNotNull {
            when (it.memberName) {
                "SSEKMSKeyId" -> modeled(it, "sse_kms_key_id")
                "SSEKMSEncryptionContext" -> modeled(it, "sse_kms_encryption_context")
                else -> null
            }
        })
        val output = source.expectShape(TmModelProjection.tmId("UploadOutput"), StructureShape::class.java)
        put(output.id, listOf(
            runtime("metrics", metrics, Construction.REQUIRED, "Snapshot of transfer metrics at completion.")
                .copy(builderVisibility = "pub(crate)", debug = false),
        ) + output.members().mapNotNull {
            when (it.memberName) {
                "SSEKMSKeyId" -> modeled(it, "sse_kms_key_id")
                "SSEKMSEncryptionContext" -> modeled(it, "sse_kms_encryption_context")
                else -> null
            }
        } + requestIds(output))
        for (name in listOf("ObjectMetadata", "ChunkMetadata")) {
            val shape = source.expectShape(TmModelProjection.tmId(name), StructureShape::class.java)
            put(shape.id, shape.members().mapNotNull {
                when {
                    name == "ObjectMetadata" && it.memberName in setOf("ContentLength", "ContentRange") ->
                        modeled(it, sourceSymbols.toMemberName(it), "pub(crate)")
                    else -> null
                }
            } + requestIds(shape))
        }
    }

    /** Remove only customized members from the ordinary renderer; retain the original model for audit. */
    fun emissionModel(): Model {
        val builder = source.toBuilder()
        fields.forEach { (id, additions) ->
            val shape = source.expectShape(id, StructureShape::class.java).toBuilder()
            additions.mapNotNull { it.sourceMember }.forEach { shape.removeMember(it.memberName) }
            val emitted = shape.build()
            val names = emitted.members().map { sourceSymbols.toMemberName(it) } + additions.map { it.name }
            require(names.size == names.toSet().size) {
                "TM member customization collides with a modeled member on $id; review its mapping"
            }
            builder.addShape(emitted)
        }
        return builder.build()
    }

    fun report(projection: TmModelProjection.Result): ObjectNode {
        val custom = Node.objectNodeBuilder()
        fields.toSortedMap().forEach { (shape, additions) ->
            additions.sortedBy { it.name }.forEach { field ->
                val item = Node.objectNodeBuilder()
                    .withMember("rustType", field.valueSymbol.rustType().render())
                    .withMember("construction", field.construction.name.lowercase())
                    .withMember("visibility", field.visibility.ifEmpty { "private" })
                    .withMember("builderVisibility", field.methodVisibility)
                    .withMember("sensitive", sensitive(field))
                    .withMember("debug", field.debug)
                    .withMember("synthetic", field.sourceMember?.let { projection.memberSources[it.id]?.isEmpty() } == true)
                    .withMember("sources", Node.fromStrings(
                        field.sourceMember?.let { projection.memberSources[it.id] ?: listOf(it.id) }
                            .orEmpty().map { it.toString() },
                    ))
                field.runtime?.let {
                    item.withMember("ownership", "tm").withMember("cfg", "not(s3_tm_out_of_tree)")
                        .withMember("clone", it.clone).withMember("partialEq", it.partialEq)
                }
                custom.withMember("$shape\$${field.name}", item.build())
            }
        }
        val excluded = Node.objectNodeBuilder()
        projection.excludedMembers.toSortedMap().forEach { (id, reason) -> excluded.withMember(id.toString(), reason) }
        val requestIds = Node.objectNodeBuilder()
        RequestIdExt.containers.forEach { id ->
            RequestIdExt.identifiers.forEach {
                requestIds.withMember(id.withMember(it.member).toString(), it.header)
            }
        }
        return Node.objectNodeBuilder().withMember("schemaVersion", 1)
            .withMember("defaultPolicy", "Generate modeled members and their reachable values.")
            .withMember("valueCustomizations", Node.objectNodeBuilder()
                .withMember("S3Expires", "UploadInput.expires is DateTime; metadata.expires_string preserves raw strings.")
                .withMember("S3Optionality", "Remove boolean/numeric defaults; preserve omission of service-defaulted inputs.")
                .withMember("RequestIdExt", requestIds.build()).build())
            .withMember("customizedMembers", custom.build()).withMember("excludedMembers", excluded.build()).build()
    }

    private fun RustWriter.condition(field: Field) {
        if (field.gated) rust("##[cfg(not(s3_tm_out_of_tree))]")
    }

    internal fun RustWriter.fieldDocs(field: Field) {
        if (field.sourceMember != null) {
            documentShape(field.sourceMember, source)
            deprecatedShape(field.sourceMember)
            if (field.documentation.isNotEmpty()) docs(field.documentation)
        } else {
            docs(field.documentation)
        }
    }

    private fun sensitive(field: Field): Boolean = field.sourceMember?.let {
        it.hasTrait(SensitiveTrait::class.java) || source.expectShape(it.target).hasTrait(SensitiveTrait::class.java)
    } ?: false

    private fun RustWriter.debug(field: Field, formatter: String, shape: StructureShape) {
        if (!field.debug) return
        condition(field)
        val value = if (sensitive(field) || shape.hasTrait(SensitiveTrait::class.java)) {
            "\"*** Sensitive Data Redacted ***\""
        } else "self.${field.name}"
        rust("$formatter.field(\"${field.name}\", &$value);")
    }

    fun structureCustomization() = object : StructureCustomization() {
        override fun section(section: StructureSection): Writable = writable {
            val additions = fields[section.shape.id].orEmpty()
            when (section) {
                is StructureSection.AdditionalFields -> additions.forEach { field ->
                    fieldDocs(field)
                    condition(field)
                    rust("${field.visibility} ${field.name}: #T,", field.valueSymbol)
                }
                is StructureSection.AdditionalDebugFields -> additions.forEach { debug(it, section.formatterName, section.shape) }
                is StructureSection.AdditionalTraitImpls -> if (additions.isNotEmpty()) {
                    rustBlock("impl #T", sourceSymbols.toSymbol(section.shape)) {
                        additions.forEach { field ->
                            fieldDocs(field)
                            condition(field)
                            val getter = field.valueAccessor
                            val visibility = if (field.visibility == "pub(crate)") "pub(crate)" else "pub"
                            if (visibility == "pub(crate)") rust("##[allow(dead_code)]")
                            rustBlock("$visibility fn ${field.accessor}(&self) -> #T", getter.symbol) {
                                rust(getter.expression)
                            }
                        }
                        additions.filter { it.runtime == inputStream }.forEach { field ->
                            docs("Takes the upload stream, leaving an empty stream in its place.")
                            condition(field)
                            rust("##[allow(dead_code)]")
                            rustBlock("pub(crate) fn take_${field.name}(&mut self) -> #T", field.coreSymbol) {
                                rust("#T(&mut self.${field.name})", RuntimeType.std.resolve("mem::take"))
                            }
                        }
                    }
                    if (section.shape.id == TmModelProjection.id("GetObjectRequest")) {
                        val value = sourceSymbols.toSymbol(section.shape)
                        val builder = sourceSymbols.symbolForBuilder(section.shape)
                        rustBlock("impl #T<#T> for #T", RuntimeType.From, value, builder) {
                            rustBlock("fn from(value: #T) -> Self", value) {
                                rust("Self {")
                                section.shape.members().forEach {
                                    val name = sourceSymbols.toMemberName(it)
                                    rust("$name: value.$name,")
                                }
                                additions.forEach { field ->
                                    condition(field)
                                    rust("${field.name}: value.${field.name},")
                                }
                                rust("}")
                            }
                        }
                    }
                }
            }
        }
    }

    fun builderCustomization() = object : BuilderCustomization() {
        override fun section(section: BuilderSection): Writable = writable {
            val additions = fields[section.shape.id].orEmpty()
            when (section) {
                is BuilderSection.AdditionalFields -> additions.forEach { field ->
                    condition(field)
                    rust("pub(crate) ${field.name}: #T,", field.builderSymbol)
                }
                is BuilderSection.AdditionalDebugFields -> additions.forEach { debug(it, section.formatterName, section.shape) }
                is BuilderSection.AdditionalFieldsInBuild -> additions.forEach { field ->
                    condition(field)
                    val value = when (field.construction) {
                        Construction.OPTIONAL -> "self.${field.name}"
                        Construction.DEFAULT -> "self.${field.name}.unwrap_or_default()"
                        Construction.REQUIRED -> "self.${field.name}.expect(\"${field.name} must be set\")"
                    }
                    rust("${field.name}: $value,")
                }
                is BuilderSection.AdditionalMethods -> additions.forEach { field ->
                    val name = field.name.removePrefix("_")
                    fieldDocs(field)
                    condition(field)
                    format(field.coreSymbol)
                    val input = field.argument
                    if (field.methodVisibility != "pub") rust("##[allow(dead_code)]")
                    rustBlock("${field.methodVisibility} fn $name(mut self, ${input.argument}) -> Self") {
                        rust("self.${field.name} = #T(${input.value}); self", RuntimeType.Option.resolve("Some"))
                    }
                    fieldDocs(field)
                    condition(field)
                    if (field.methodVisibility != "pub") rust("##[allow(dead_code)]")
                    rustBlock("${field.methodVisibility} fn set_$name(mut self, input: #T) -> Self", field.builderSymbol) {
                        rust("self.${field.name} = input; self")
                    }
                    fieldDocs(field)
                    condition(field)
                    if (field.methodVisibility != "pub") rust("##[allow(dead_code)]")
                    rustBlock("${field.methodVisibility} fn get_$name(&self) -> #T", field.builderGetterSymbol) {
                        rust("&self.${field.name}")
                    }
                }
            }
        }
    }
}

private const val APPEND_DOCS =
    "Appends the body to the end of the object instead of replacing it, or creates the object if it does not exist. " +
        "Supported only for S3 Express One Zone directory buckets. The upload fails with " +
        "`ErrorKind::InputInvalid` before any request when the bucket name does not end in `--x-s3`. S3 itself " +
        "rejects a write offset on a general purpose bucket, but an S3-compatible server may ignore the header " +
        "and replace the object instead of appending to it, so the transfer checks the bucket.\n\n" +
        "The upload is sent as one PutObject with `x-amz-write-offset-bytes` and never as a multipart upload. " +
        "It fails with `ErrorKind::InputInvalid` before any request when the body is larger than 5 GB, has no " +
        "upper bound on its size, or is a [`PartStream`](crate::io::PartStream).\n\n" +
        "When `write_offset_bytes`, `if_match` and the algorithm of `checksum_strategy` are all set, the " +
        "PutObject is sent with them and no other request. When any is unset, the transfer sends a HeadObject " +
        "first: each value that is set must match the object, and the unset ones are taken from it. A value " +
        "that does not match fails the upload as a service error with code `PreconditionFailed` before PutObject " +
        "is sent. A missing object has size 0 and no ETag, and is created by the append. Setting " +
        "`write_offset_bytes` without `append(true)` fails with `ErrorKind::InputInvalid`. The checksum type of " +
        "`checksum_strategy` has no effect in append mode.\n\n" +
        "The checksum sent with an append covers only the data in this request, not the object, and it must use " +
        "the object's checksum algorithm; S3 rejects the append otherwise. An expected value set on " +
        "`checksum_strategy` is sent as the checksum of this request's data. S3 treats an append sent without a " +
        "checksum as CRC64NVME, so a new object created with no checksum algorithm set uses CRC64NVME.\n\n" +
        "Values taken from a HeadObject race with other writers to the same object: the append goes after " +
        "whatever the HeadObject saw, and appends by others before it are not reported. To append at a known " +
        "position, set all three.\n\n" +
        "S3 validates the append and its error is returned unchanged as a service error, for example " +
        "`InvalidWriteOffset` or `PreconditionFailed`. The transfer does not retry beyond the SDK's retries.\n\n" +
        "The transfer does not order appends to the same object. Start an append only after the previous one " +
        "has finished."
