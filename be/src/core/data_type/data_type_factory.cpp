// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.
// This file is copied from
// https://github.com/ClickHouse/ClickHouse/blob/master/src/DataTypes/DataTypeFactory.cpp
// and modified by Doris

#include "core/data_type/data_type_factory.hpp"

#include <arrow/type.h>
#include <fmt/format.h>
#include <gen_cpp/data.pb.h>
#include <gen_cpp/segment_v2.pb.h>
#include <gen_cpp/types.pb.h>
#include <glog/logging.h>
#include <stddef.h>
#include <stdint.h>

#include <algorithm>
#include <boost/iterator/iterator_facade.hpp>
#include <memory>
#include <ostream>

#include "common/consts.h"
#include "common/exception.h"
#include "common/status.h"
#include "core/assert_cast.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_agg_state.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_bitmap.h"
#include "core/data_type/data_type_date.h"
#include "core/data_type/data_type_date_or_datetime_v2.h"
#include "core/data_type/data_type_date_time.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_file.h"
#include "core/data_type/data_type_fixed_length_object.h"
#include "core/data_type/data_type_hll.h"
#include "core/data_type/data_type_ipv4.h"
#include "core/data_type/data_type_ipv6.h"
#include "core/data_type/data_type_jsonb.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nothing.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_quantilestate.h"
#include "core/data_type/data_type_spatial.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type/data_type_time.h"
#include "core/data_type/data_type_timestamp_ns.h"
#include "core/data_type/data_type_timestamptz.h"
#include "core/data_type/data_type_uint.h"
#include "core/data_type/data_type_uuid.h"
#include "core/data_type/data_type_varbinary.h"
#include "core/data_type/data_type_variant.h"
#include "core/data_type/data_type_variant_v2.h"
#include "core/data_type/define_primitive_type.h"
#include "core/data_type/primitive_type_thrift.h"
#include "core/types.h"
#include "core/uint128.h"
#include "core/value/variant/variant_template_paths.h"
#include "storage/olap_common.h"

namespace doris {
DataTypePtr DataTypeFactory::create_data_type(const TabletColumn& col_desc, bool is_nullable) {
    DataTypePtr nested = nullptr;
    if (col_desc.type() == FieldType::OLAP_FIELD_TYPE_AGG_STATE) {
        DataTypes dataTypes;
        for (UInt32 i = 0; i < col_desc.get_subtype_count(); i++) {
            dataTypes.push_back(create_data_type(col_desc.get_sub_column(i)));
        }
        nested = std::make_shared<DataTypeAggState>(
                dataTypes, col_desc.get_result_is_nullable(), col_desc.get_aggregation_name(),
                col_desc.get_be_exec_version(), col_desc.get_agg_state_result_type());
    } else if (col_desc.type() == FieldType::OLAP_FIELD_TYPE_ARRAY) {
        DCHECK(col_desc.get_subtype_count() == 1);
        nested = std::make_shared<DataTypeArray>(create_data_type(col_desc.get_sub_column(0)));
    } else if (col_desc.type() == FieldType::OLAP_FIELD_TYPE_MAP) {
        DCHECK(col_desc.get_subtype_count() == 2);
        nested = std::make_shared<DataTypeMap>(create_data_type(col_desc.get_sub_column(0)),
                                               create_data_type(col_desc.get_sub_column(1)));
    } else if (col_desc.type() == FieldType::OLAP_FIELD_TYPE_STRUCT) {
        DCHECK(col_desc.get_subtype_count() >= 1);
        size_t col_size = col_desc.get_subtype_count();
        DataTypes dataTypes;
        Strings names;
        dataTypes.reserve(col_size);
        names.reserve(col_size);
        for (UInt32 i = 0; i < col_size; i++) {
            dataTypes.push_back(create_data_type(col_desc.get_sub_column(i)));
            names.push_back(col_desc.get_sub_column(i).name());
        }
        nested = std::make_shared<DataTypeStruct>(dataTypes, names);
    } else if (col_desc.type() == FieldType::OLAP_FIELD_TYPE_VARIANT) {
        nested = std::make_shared<DataTypeVariantV2>(col_desc.variant_max_subcolumns_count(),
                                                     col_desc.variant_enable_doc_mode());
    } else {
        nested = _create_primitive_data_type(col_desc.type(), col_desc.precision(), col_desc.frac(),
                                             col_desc.length());
    }

    if ((is_nullable || col_desc.is_nullable()) && nested) {
        return make_nullable(nested);
    }
    return nested;
}

DataTypePtr DataTypeFactory::_create_primitive_data_type(const FieldType& type, int precision,
                                                         int scale, int length) const {
    DataTypePtr result = nullptr;
    switch (type) {
    case FieldType::OLAP_FIELD_TYPE_BOOL:
        result = std::make_shared<DataTypeUInt8>();
        break;
    case FieldType::OLAP_FIELD_TYPE_TINYINT:
        result = std::make_shared<DataTypeInt8>();
        break;
    case FieldType::OLAP_FIELD_TYPE_SMALLINT:
        result = std::make_shared<DataTypeInt16>();
        break;
    case FieldType::OLAP_FIELD_TYPE_INT:
        result = std::make_shared<DataTypeInt32>();
        break;
    case FieldType::OLAP_FIELD_TYPE_UNSIGNED_INT:
        result = std::make_shared<DataTypeUInt32>();
        break;
    case FieldType::OLAP_FIELD_TYPE_FLOAT:
        result = std::make_shared<DataTypeFloat32>();
        break;
    case FieldType::OLAP_FIELD_TYPE_BIGINT:
        result = std::make_shared<DataTypeInt64>();
        break;
    case FieldType::OLAP_FIELD_TYPE_UNSIGNED_BIGINT:
        result = std::make_shared<DataTypeUInt64>();
        break;
    case FieldType::OLAP_FIELD_TYPE_LARGEINT:
        result = std::make_shared<DataTypeInt128>();
        break;
    case FieldType::OLAP_FIELD_TYPE_IPV4:
        result = std::make_shared<DataTypeIPv4>();
        break;
    case FieldType::OLAP_FIELD_TYPE_IPV6:
        result = std::make_shared<DataTypeIPv6>();
        break;
    case FieldType::OLAP_FIELD_TYPE_UUID:
        result = std::make_shared<DataTypeUUID>();
        break;
    case FieldType::OLAP_FIELD_TYPE_DATE:
        result = std::make_shared<DataTypeDate>();
        break;
    case FieldType::OLAP_FIELD_TYPE_DATEV2:
        result = std::make_shared<DataTypeDateV2>();
        break;
    case FieldType::OLAP_FIELD_TYPE_DATETIMEV2:
        result = create_datetimev2(scale);
        break;
    case FieldType::OLAP_FIELD_TYPE_TIMEV2:
        result = std::make_shared<DataTypeTimeV2>(scale);
        break;
    case FieldType::OLAP_FIELD_TYPE_TIMESTAMP_NS:
        result = std::make_shared<DataTypeTimeStampNs>();
        break;
    case FieldType::OLAP_FIELD_TYPE_TIMESTAMPTZ:
        result = std::make_shared<DataTypeTimeStampTz>(scale);
        break;
    case FieldType::OLAP_FIELD_TYPE_DATETIME:
        result = std::make_shared<DataTypeDateTime>();
        break;
    case FieldType::OLAP_FIELD_TYPE_DOUBLE:
        result = std::make_shared<DataTypeFloat64>();
        break;
    case FieldType::OLAP_FIELD_TYPE_CHAR:
        result = std::make_shared<DataTypeString>(length, TYPE_CHAR);
        break;
    case FieldType::OLAP_FIELD_TYPE_VARCHAR:
        result = std::make_shared<DataTypeString>(-1, TYPE_VARCHAR);
        break;
    case FieldType::OLAP_FIELD_TYPE_STRING:
        result = std::make_shared<DataTypeString>(-1, TYPE_STRING);
        break;
    case FieldType::OLAP_FIELD_TYPE_VARIANT:
        result = std::make_shared<DataTypeVariant>(0, false);
        break;
    case FieldType::OLAP_FIELD_TYPE_JSONB:
        result = std::make_shared<DataTypeJsonb>();
        break;
    case FieldType::OLAP_FIELD_TYPE_HLL:
        result = std::make_shared<DataTypeHLL>();
        break;
    case FieldType::OLAP_FIELD_TYPE_BITMAP:
        result = std::make_shared<DataTypeBitMap>();
        break;
    case FieldType::OLAP_FIELD_TYPE_DECIMAL:
        result = std::make_shared<DataTypeDecimalV2>(27, 9, precision, scale);
        break;
    case FieldType::OLAP_FIELD_TYPE_QUANTILE_STATE:
        result = std::make_shared<DataTypeQuantileState>();
        break;
    case FieldType::OLAP_FIELD_TYPE_DECIMAL32:
    case FieldType::OLAP_FIELD_TYPE_DECIMAL64:
    case FieldType::OLAP_FIELD_TYPE_DECIMAL128I:
    case FieldType::OLAP_FIELD_TYPE_DECIMAL256:
        result = create_decimal(precision, scale, false);
        break;
    default:
        throw doris::Exception(ErrorCode::INTERNAL_ERROR, "Unsupported FieldType: {}",
                               static_cast<int>(type));
    }
    return result;
}

DataTypePtr DataTypeFactory::create_data_type(const PColumnMeta& pcolumn) {
    DataTypePtr nested = nullptr;
    switch (pcolumn.type()) {
    case PGenericType::UINT8:
        nested = std::make_shared<DataTypeUInt8>();
        break;
    case PGenericType::INT8:
        nested = std::make_shared<DataTypeInt8>();
        break;
    case PGenericType::INT16:
        nested = std::make_shared<DataTypeInt16>();
        break;
    case PGenericType::INT32:
        nested = std::make_shared<DataTypeInt32>();
        break;
    case PGenericType::INT64:
        nested = std::make_shared<DataTypeInt64>();
        break;
    case PGenericType::INT128:
        nested = std::make_shared<DataTypeInt128>();
        break;
    case PGenericType::FLOAT:
        nested = std::make_shared<DataTypeFloat32>();
        break;
    case PGenericType::DOUBLE:
        nested = std::make_shared<DataTypeFloat64>();
        break;
    case PGenericType::IPV4:
        nested = std::make_shared<DataTypeIPv4>();
        break;
    case PGenericType::IPV6:
        nested = std::make_shared<DataTypeIPv6>();
        break;
    case PGenericType::UUID:
        nested = std::make_shared<DataTypeUUID>();
        break;
    case PGenericType::STRING:
        nested = std::make_shared<DataTypeString>();
        break;
    case PGenericType::VARIANT: {
        using WireFormat = DataTypeVariantV2::WireFormat;
        // Older V1 writers omit the doc-mode field and end at the sparse map.
        // The later V1 layout includes a doc-value map even for doc_mode=false.
        auto wire_format = WireFormat::V1;
        if (pcolumn.variant_is_v2()) {
            wire_format = WireFormat::V2;
        } else if (pcolumn.has_variant_enable_doc_mode()) {
            wire_format = WireFormat::V1_WITH_DOC_VALUE;
        }
        nested =
                std::make_shared<DataTypeVariantV2>(pcolumn.variant_max_subcolumns_count(),
                                                    pcolumn.variant_enable_doc_mode(), wire_format);
        break;
    }
    case PGenericType::JSONB:
        nested = std::make_shared<DataTypeJsonb>();
        break;
    case PGenericType::DATE:
        nested = std::make_shared<DataTypeDate>();
        break;
    case PGenericType::DATEV2:
        nested = std::make_shared<DataTypeDateV2>();
        break;
    case PGenericType::DATETIMEV2:
        nested = std::make_shared<DataTypeDateTimeV2>(pcolumn.decimal_param().scale());
        break;
    case PGenericType::TIMESTAMP_NS:
        nested = std::make_shared<DataTypeTimeStampNs>();
        break;
    case PGenericType::DATETIME:
        nested = std::make_shared<DataTypeDateTime>();
        break;
    case PGenericType::TIMESTAMPTZ:
        nested = std::make_shared<DataTypeTimeStampTz>(pcolumn.decimal_param().scale());
        break;
    case PGenericType::DECIMAL32:
        nested = std::make_shared<DataTypeDecimal32>(pcolumn.decimal_param().precision(),
                                                     pcolumn.decimal_param().scale());
        break;
    case PGenericType::DECIMAL64:
        nested = std::make_shared<DataTypeDecimal64>(pcolumn.decimal_param().precision(),
                                                     pcolumn.decimal_param().scale());
        break;
    case PGenericType::DECIMAL128:
        nested = std::make_shared<DataTypeDecimalV2>(
                BeConsts::MAX_DECIMALV2_PRECISION, BeConsts::MAX_DECIMALV2_SCALE,
                pcolumn.decimal_param().precision(), pcolumn.decimal_param().scale());
        break;
    case PGenericType::DECIMAL128I:
        nested = std::make_shared<DataTypeDecimal128>(pcolumn.decimal_param().precision(),
                                                      pcolumn.decimal_param().scale());
        break;
    case PGenericType::DECIMAL256:
        nested = std::make_shared<DataTypeDecimal256>(pcolumn.decimal_param().precision(),
                                                      pcolumn.decimal_param().scale());
        break;
    case PGenericType::BITMAP:
        nested = std::make_shared<DataTypeBitMap>();
        break;
    case PGenericType::HLL:
        nested = std::make_shared<DataTypeHLL>();
        break;
    case PGenericType::GEOMETRY:
    case PGenericType::GEOGRAPHY:
        nested = std::make_shared<DataTypeSpatial>(
                pcolumn.type() == PGenericType::GEOMETRY ? TYPE_GEOMETRY : TYPE_GEOGRAPHY,
                pcolumn.has_spatial_crs() ? pcolumn.spatial_crs() : "OGC:CRS84",
                pcolumn.spatial_algorithm());
        break;
    case PGenericType::VARBINARY:
        nested = std::make_shared<DataTypeVarbinary>(pcolumn.varbinary_length());
        break;
    case PGenericType::LIST:
        DCHECK(pcolumn.children_size() == 1);
        nested = std::make_shared<DataTypeArray>(create_data_type(pcolumn.children(0)));
        break;
    case PGenericType::FIXEDLENGTHOBJECT:
        nested = std::make_shared<DataTypeFixedLengthObject>();
        break;
    case PGenericType::MAP:
        DCHECK(pcolumn.children_size() == 2);
        // here to check pcolumn is list?
        nested = std::make_shared<DataTypeMap>(create_data_type(pcolumn.children(0)),
                                               create_data_type(pcolumn.children(1)));
        break;
    case PGenericType::FILE: {
        DataTypes children;
        Strings names;
        for (const auto& child : pcolumn.children()) {
            children.push_back(create_data_type(child));
            names.push_back(child.name());
        }
        nested = std::make_shared<DataTypeFile>(children, names);
        break;
    }
    case PGenericType::STRUCT: {
        int col_size = pcolumn.children_size();
        DCHECK(col_size >= 1);
        DataTypes dataTypes;
        Strings names;
        dataTypes.reserve(col_size);
        names.reserve(col_size);
        for (int i = 0; i < col_size; i++) {
            dataTypes.push_back(create_data_type(pcolumn.children(i)));
            names.push_back(pcolumn.children(i).name());
        }
        nested = std::make_shared<DataTypeStruct>(dataTypes, names);
        break;
    }
    case PGenericType::QUANTILE_STATE: {
        nested = std::make_shared<DataTypeQuantileState>();
        break;
    }
    case PGenericType::TIME:
    case PGenericType::TIMEV2: {
        nested = std::make_shared<DataTypeTimeV2>(pcolumn.decimal_param().scale());
        break;
    }
    case PGenericType::AGG_STATE: {
        DataTypes sub_types;
        for (auto child : pcolumn.children()) {
            sub_types.push_back(create_data_type(child));
        }
        nested = std::make_shared<DataTypeAggState>(
                sub_types, pcolumn.result_is_nullable(), pcolumn.function_name(),
                pcolumn.be_exec_version(),
                pcolumn.has_agg_state_result_type()
                        ? create_data_type(pcolumn.agg_state_result_type(), false)
                        : nullptr);
        break;
    }
    default: {
        throw doris::Exception(ErrorCode::INTERNAL_ERROR, "Unknown data type: {}", pcolumn.type());
        return nullptr;
    }
    }

    if (nested && pcolumn.is_nullable() > 0) {
        return make_nullable(nested);
    }
    return nested;
}

DataTypePtr DataTypeFactory::create_data_type(const segment_v2::ColumnMetaPB& pcolumn) {
    DataTypePtr nested = nullptr;
    if (pcolumn.type() == static_cast<int>(FieldType::OLAP_FIELD_TYPE_AGG_STATE)) {
        DataTypes data_types;
        for (const auto& child : pcolumn.children_columns()) {
            // ARRAY/MAP serialized aggregate states append their physical offset stream after the
            // logical argument columns. It is storage metadata, not an aggregate argument type.
            if (child.type() == static_cast<int>(FieldType::OLAP_FIELD_TYPE_UNSIGNED_BIGINT)) {
                continue;
            }
            data_types.push_back(DataTypeFactory::instance().create_data_type(child));
        }
        nested = std::make_shared<DataTypeAggState>(
                data_types, pcolumn.result_is_nullable(), pcolumn.function_name(),
                pcolumn.be_exec_version(),
                pcolumn.has_agg_state_result_type()
                        ? create_data_type(pcolumn.agg_state_result_type(), false)
                        : nullptr);
    } else if (pcolumn.type() == static_cast<int>(FieldType::OLAP_FIELD_TYPE_ARRAY)) {
        // Item subcolumn and length subcolumn, for sparse columns only subcolumn
        DCHECK_GE(pcolumn.children_columns().size(), 1) << pcolumn.DebugString();
        nested = std::make_shared<DataTypeArray>(create_data_type(pcolumn.children_columns(0)));
    } else if (pcolumn.type() == static_cast<int>(FieldType::OLAP_FIELD_TYPE_MAP)) {
        DCHECK_GE(pcolumn.children_columns().size(), 2) << pcolumn.DebugString();
        nested = std::make_shared<DataTypeMap>(create_data_type(pcolumn.children_columns(0)),
                                               create_data_type(pcolumn.children_columns(1)));
    } else if (pcolumn.type() == static_cast<int>(FieldType::OLAP_FIELD_TYPE_STRUCT)) {
        DCHECK_GE(pcolumn.children_columns().size(), 1);
        Int32 col_size = pcolumn.children_columns().size();
        DataTypes dataTypes(col_size);
        Strings names(col_size);
        for (Int32 i = 0; i < col_size; i++) {
            dataTypes[i] = create_data_type(pcolumn.children_columns(i));
        }
        nested = std::make_shared<DataTypeStruct>(dataTypes, names);
    } else {
        // TODO add precision and frac
        nested = _create_primitive_data_type(static_cast<FieldType>(pcolumn.type()),
                                             pcolumn.precision(), pcolumn.frac(), -1);
    }

    if (pcolumn.is_nullable() && nested) {
        return make_nullable(nested);
    }
    return nested;
}

DataTypePtr DataTypeFactory::create_data_type(const PrimitiveType primitive_type, bool is_nullable,
                                              int precision, int scale, int len) {
    DataTypePtr nested = nullptr;
    DataTypes subTypes;
    switch (primitive_type) {
    case TYPE_BOOLEAN:
        nested = std::make_shared<DataTypeUInt8>();
        break;
    case TYPE_TINYINT:
        nested = std::make_shared<DataTypeInt8>();
        break;
    case TYPE_SMALLINT:
        nested = std::make_shared<DataTypeInt16>();
        break;
    case TYPE_INT:
        nested = std::make_shared<DataTypeInt32>();
        break;
    case TYPE_FLOAT:
        nested = std::make_shared<DataTypeFloat32>();
        break;
    case TYPE_BIGINT:
        nested = std::make_shared<DataTypeInt64>();
        break;
    case TYPE_LARGEINT:
        nested = std::make_shared<DataTypeInt128>();
        break;
    case TYPE_IPV4:
        nested = std::make_shared<DataTypeIPv4>();
        break;
    case TYPE_IPV6:
        nested = std::make_shared<DataTypeIPv6>();
        break;
    case TYPE_UUID:
        nested = std::make_shared<DataTypeUUID>();
        break;
    case TYPE_DATE:
        nested = std::make_shared<DataTypeDate>();
        break;
    case TYPE_DATEV2:
        nested = std::make_shared<DataTypeDateV2>();
        break;
    case TYPE_DATETIMEV2:
        nested = create_datetimev2(scale);
        break;
    case TYPE_TIMESTAMP_NS:
        nested = std::make_shared<DataTypeTimeStampNs>();
        break;
    case TYPE_DATETIME:
        nested = std::make_shared<DataTypeDateTime>();
        break;
    case TYPE_TIMEV2:
        nested = std::make_shared<DataTypeTimeV2>(scale);
        break;
    case TYPE_TIMESTAMPTZ:
        nested = std::make_shared<DataTypeTimeStampTz>(scale);
        break;
    case TYPE_DOUBLE:
        nested = std::make_shared<DataTypeFloat64>();
        break;
    case TYPE_VARIANT:
        nested = std::make_shared<DataTypeVariant>(0, false);
        break;
    case TYPE_STRING:
    case TYPE_CHAR:
    case TYPE_VARCHAR:
        nested = std::make_shared<DataTypeString>(len, primitive_type);
        break;
    case TYPE_BINARY:
        nested = std::make_shared<DataTypeString>(len, TYPE_STRING);
        break;
    case TYPE_JSONB:
        nested = std::make_shared<DataTypeJsonb>();
        break;
    case TYPE_HLL:
        nested = std::make_shared<DataTypeHLL>();
        break;
    case TYPE_BITMAP:
        nested = std::make_shared<DataTypeBitMap>();
        break;
    case TYPE_DECIMALV2:
        nested = std::make_shared<DataTypeDecimalV2>(27, 9, precision, scale);
        break;
    case TYPE_QUANTILE_STATE:
        nested = std::make_shared<DataTypeQuantileState>();
        break;
    case TYPE_DECIMAL32:
    case TYPE_DECIMAL64:
    case TYPE_DECIMAL128I:
    case TYPE_DECIMAL256:
        nested = create_decimal(precision, scale, false);
        break;
    // Just Mock A NULL Type in Vec Exec Engine
    case TYPE_NULL: {
        auto temp_nested = std::make_shared<DataTypeUInt8>();
        temp_nested->set_null_literal(true);
        nested = std::move(temp_nested);
        break;
    }
    case TYPE_FILE:
        nested = std::make_shared<DataTypeFile>();
        break;
    case TYPE_VARBINARY:
        nested = std::make_shared<DataTypeVarbinary>(len, TYPE_VARBINARY);
        break;
    case TYPE_GEOMETRY:
        nested = std::make_shared<DataTypeSpatial>(TYPE_GEOMETRY);
        break;
    case TYPE_GEOGRAPHY:
        nested = std::make_shared<DataTypeSpatial>(TYPE_GEOGRAPHY, "OGC:CRS84", "spherical");
        break;
    case TYPE_AGG_STATE:
    case TYPE_ARRAY:
    case TYPE_MAP:
    case TYPE_STRUCT: {
        throw Exception(ErrorCode::INTERNAL_ERROR, "Nested type should not reach here {}",
                        type_to_string(primitive_type));
        break;
    }
    default:
        throw Exception(ErrorCode::INTERNAL_ERROR, "invalid PrimitiveType: {}",
                        type_to_string(primitive_type));
        break;
    }

    if (nested && is_nullable) {
        return make_nullable(nested);
    }
    return nested;
}

DataTypePtr DataTypeFactory::create_data_type(const std::vector<TTypeNode>& types, int* idx,
                                              bool is_nullable) {
    DCHECK_GE(*idx, 0);
    DCHECK_LT(*idx, types.size());
    DataTypePtr nested = nullptr;
    const TTypeNode& node = types[*idx];
    switch (node.type) {
    case TTypeNodeType::AGG_STATE: {
        DORIS_CHECK(node.agg_state != nullptr);
        const auto& signature = *node.agg_state;
        DataTypes args;
        for (const auto& arg : signature.sub_types) {
            args.push_back(create_data_type(arg, arg.is_nullable));
        }
        nested = std::make_shared<DataTypeAggState>(
                args, signature.result_is_nullable, signature.function_name,
                signature.be_exec_version,
                signature.__isset.result_type ? create_data_type(signature.result_type, false)
                                              : nullptr);
        break;
    }
    case TTypeNodeType::SCALAR: {
        DCHECK(node.__isset.scalar_type);
        const TScalarType& scalar_type = node.scalar_type;
        if (scalar_type.type == TPrimitiveType::GEOMETRY ||
            scalar_type.type == TPrimitiveType::GEOGRAPHY) {
            if (!scalar_type.__isset.spatial_crs) {
                throw Exception(ErrorCode::INVALID_ARGUMENT,
                                "Missing spatial CRS in type descriptor");
            }
            if (scalar_type.type == TPrimitiveType::GEOGRAPHY &&
                !scalar_type.__isset.spatial_algorithm) {
                throw Exception(ErrorCode::INVALID_ARGUMENT,
                                "Missing geography edge algorithm in type descriptor");
            }
            const auto primitive_type = thrift_to_type(scalar_type.type);
            DataTypePtr spatial_type = std::make_shared<DataTypeSpatial>(
                    primitive_type, scalar_type.spatial_crs,
                    scalar_type.__isset.spatial_algorithm ? scalar_type.spatial_algorithm : "");
            return is_nullable ? make_nullable(spatial_type) : spatial_type;
        }
        if (scalar_type.type == TPrimitiveType::VARIANT) {
            DCHECK(scalar_type.variant_max_subcolumns_count >= 0)
                    << "count is: " << scalar_type.variant_max_subcolumns_count;
            bool doc_mode = scalar_type.__isset.variant_enable_doc_mode
                                    ? scalar_type.variant_enable_doc_mode
                                    : false;
            VariantTemplatePathsPtr template_paths;
            if (scalar_type.__isset.variant_template_paths &&
                !scalar_type.variant_template_paths.empty()) {
                std::vector<VariantTemplatePath> paths;
                paths.reserve(scalar_type.variant_template_paths.size());
                // The first matching field decides how a number is read, so an entry with a part
                // missing cannot be skipped on its own: the fields after it would match in its
                // place. The template is then left out as a whole.
                bool complete = true;
                for (const TVariantTemplatePath& path : scalar_type.variant_template_paths) {
                    if (!path.__isset.pattern || !path.__isset.is_glob || !path.__isset.type) {
                        complete = false;
                        break;
                    }
                    paths.push_back({.pattern = path.pattern,
                                     .is_glob = path.is_glob,
                                     .type = thrift_to_type(path.type)});
                }
                if (complete) {
                    template_paths = std::make_shared<const VariantTemplatePaths>(std::move(paths));
                }
            }
            DataTypePtr dt = std::make_shared<DataTypeVariantV2>(
                    scalar_type.variant_max_subcolumns_count, doc_mode, std::move(template_paths));
            return is_nullable ? make_nullable(dt) : dt;
        }
        return create_data_type(thrift_to_type(scalar_type.type), is_nullable,
                                scalar_type.__isset.precision ? scalar_type.precision : 0,
                                scalar_type.__isset.scale ? scalar_type.scale : 0,
                                scalar_type.__isset.len ? scalar_type.len : -1);
    }
    case TTypeNodeType::ARRAY: {
        DCHECK(!node.__isset.scalar_type);
        DCHECK_LT(*idx, types.size() - 1);
        DCHECK(node.__isset.contains_nulls && node.contains_nulls.size() == 1)
                << node.__isset.contains_nulls
                << " size: " << (node.__isset.contains_nulls ? node.contains_nulls.size() : 0);
        ++(*idx);
        nested = std::make_shared<DataTypeArray>(
                create_data_type(types, idx, node.contains_nulls[0]));
        break;
    }
    case TTypeNodeType::FILE:
    case TTypeNodeType::STRUCT: {
        if (node.type == TTypeNodeType::FILE &&
            (node.struct_fields.size() != DataTypeFile::FIELD_COUNT ||
             types.size() - static_cast<size_t>(*idx) <= DataTypeFile::FIELD_COUNT)) {
            throw Exception(ErrorCode::INVALID_ARGUMENT, "Invalid FILE type descriptor");
        }
        if (node.type == TTypeNodeType::FILE) {
            for (size_t i = 0; i < DataTypeFile::FIELD_COUNT; ++i) {
                const auto& child = types[*idx + i + 1];
                if (child.type != TTypeNodeType::SCALAR || !child.__isset.scalar_type) {
                    throw Exception(ErrorCode::INVALID_ARGUMENT,
                                    "FILE requires its canonical scalar children");
                }
            }
        }
        DCHECK(!node.__isset.scalar_type);
        DCHECK_LT(*idx, types.size() - 1);
        DCHECK(!node.__isset.contains_nulls);
        DCHECK(node.__isset.struct_fields);
        DCHECK_GE(node.struct_fields.size(), 1);
        DataTypes data_types;
        Strings names;
        data_types.reserve(node.struct_fields.size());
        names.reserve(node.struct_fields.size());
        for (size_t i = 0; i < node.struct_fields.size(); i++) {
            ++(*idx);
            data_types.push_back(create_data_type(types, idx, node.struct_fields[i].contains_null));
            names.push_back(node.struct_fields[i].name);
        }
        if (node.type == TTypeNodeType::FILE) {
            nested = std::make_shared<DataTypeFile>(data_types, names);
        } else {
            nested = std::make_shared<DataTypeStruct>(data_types, names);
        }
        break;
    }
    case TTypeNodeType::MAP: {
        DCHECK(!node.__isset.scalar_type);
        DCHECK_LT(*idx, types.size() - 2);
        DCHECK_EQ(node.contains_nulls.size(), 2);
        DataTypes data_types;
        data_types.reserve(2);
        for (size_t i = 0; i < 2; i++) {
            ++(*idx);
            data_types.push_back(create_data_type(types, idx, node.contains_nulls[i]));
        }
        nested = std::make_shared<DataTypeMap>(data_types[0], data_types[1]);
        break;
    }
    default:
        throw Exception(ErrorCode::INTERNAL_ERROR, "invalid PrimitiveType: {}", (int)node.type);
        break;
    }
    if (nested && is_nullable) {
        return make_nullable(nested);
    }
    return nested;
}

DataTypePtr DataTypeFactory::create_data_type(
        const google::protobuf::RepeatedPtrField<PTypeNode>& types, int* idx, bool is_nullable) {
    DCHECK_GE(*idx, 0);
    DCHECK_LT(*idx, types.size());

    const PTypeNode& node = types.Get(*idx);
    DataTypePtr nested = nullptr;
    switch (node.type()) {
    case TTypeNodeType::SCALAR: {
        DCHECK(node.has_scalar_type());
        const PScalarType& scalar_type = node.scalar_type();
        // FIXME(gabriel): LoadChannel will set nested type as scalar type by DataType::to_protobuf
        auto primitive_type = thrift_to_type((TPrimitiveType::type)scalar_type.type());
        if (primitive_type == TYPE_ARRAY) {
            ++(*idx);
            nested = std::make_shared<DataTypeArray>(create_data_type(
                    types, idx, node.has_contains_null() ? node.contains_null() : true));
        } else if (primitive_type == TYPE_MAP) {
            DataTypes data_types;
            data_types.resize(2, nullptr);
            for (size_t i = 0; i < 2; i++) {
                ++(*idx);
                data_types[i] = create_data_type(types, idx,
                                                 node.contains_nulls_size() > 1
                                                         ? node.contains_nulls(cast_set<int>(i))
                                                         : true);
            }
            nested = std::make_shared<DataTypeMap>(data_types[0], data_types[1]);
        } else if (primitive_type == TYPE_STRUCT) {
            DataTypes data_types;
            Strings names;
            data_types.reserve(node.struct_fields_size());
            names.reserve(node.struct_fields_size());
            for (size_t i = 0; i < node.struct_fields_size(); i++) {
                const auto& field = node.struct_fields(cast_set<int>(i));
                ++(*idx);
                data_types.push_back(create_data_type(types, idx, field.contains_null()));
                names.push_back(field.name());
            }
            nested = std::make_shared<DataTypeStruct>(data_types, names);
        } else if (primitive_type == TYPE_AGG_STATE) {
            if (node.has_agg_state()) {
                const auto& state = node.agg_state();
                DataTypes args;
                for (int i = 0; i < state.sub_types_size(); ++i) {
                    args.push_back(
                            create_data_type(state.sub_types(i), state.sub_type_nullables(i)));
                }
                nested = std::make_shared<DataTypeAggState>(
                        args, state.result_is_nullable(), state.function_name(),
                        state.be_exec_version(),
                        state.has_result_type() ? create_data_type(state.result_type(), false)
                                                : nullptr);
            } else {
                nested = std::make_shared<DataTypeAggState>();
            }
        } else if (primitive_type == TYPE_GEOMETRY || primitive_type == TYPE_GEOGRAPHY) {
            // PTypeDesc must retain parameter identity, e.g. EPSG:3857 must not become CRS84.
            // Missing optional metadata represents the default type from an older sender.
            nested = std::make_shared<DataTypeSpatial>(
                    primitive_type,
                    scalar_type.has_spatial_crs() ? scalar_type.spatial_crs() : "OGC:CRS84",
                    primitive_type == TYPE_GEOGRAPHY ? scalar_type.spatial_algorithm() : "");
        } else if (primitive_type == TYPE_VARBINARY) {
            // Serialized execution types must retain VARBINARY(n)'s byte limit across RPCs.
            return create_data_type(primitive_type, is_nullable, 0, 0,
                                    scalar_type.has_len() ? scalar_type.len() : -1);
        } else if (primitive_type == TYPE_VARIANT) {
            nested = std::make_shared<DataTypeVariantV2>(node.variant_max_subcolumns_count(),
                                                         node.variant_enable_doc_mode());
        } else {
            return create_data_type(primitive_type, is_nullable,
                                    scalar_type.has_precision() ? scalar_type.precision() : 0,
                                    scalar_type.has_scale() ? scalar_type.scale() : 0);
        }
        break;
    }
    case TTypeNodeType::ARRAY: {
        ++(*idx);
        nested = std::make_shared<DataTypeArray>(create_data_type(
                types, idx, node.has_contains_null() ? node.contains_null() : true));
        break;
    }
    case TTypeNodeType::MAP: {
        DataTypes data_types;
        data_types.reserve(2);
        for (size_t i = 0; i < 2; i++) {
            ++(*idx);
            data_types.push_back(create_data_type(
                    types, idx,
                    node.contains_nulls_size() > 1 ? node.contains_nulls(cast_set<int>(i)) : true));
        }
        nested = std::make_shared<DataTypeMap>(data_types[0], data_types[1]);
        break;
    }
    case TTypeNodeType::FILE:
    case TTypeNodeType::STRUCT: {
        if (node.type() == TTypeNodeType::FILE &&
            (node.struct_fields_size() != DataTypeFile::FIELD_COUNT ||
             types.size() - *idx <= DataTypeFile::FIELD_COUNT)) {
            throw Exception(ErrorCode::INVALID_ARGUMENT, "Invalid FILE protobuf type descriptor");
        }
        if (node.type() == TTypeNodeType::FILE) {
            for (int i = 0; i < DataTypeFile::FIELD_COUNT; ++i) {
                const auto& child = types.Get(*idx + i + 1);
                if (child.type() != TTypeNodeType::SCALAR || !child.has_scalar_type()) {
                    throw Exception(ErrorCode::INVALID_ARGUMENT,
                                    "FILE requires its canonical scalar children");
                }
            }
        }
        DataTypes data_types;
        Strings names;
        data_types.reserve(node.struct_fields_size());
        names.reserve(node.struct_fields_size());
        for (size_t i = 0; i < node.struct_fields_size(); i++) {
            const auto& field = node.struct_fields(cast_set<int>(i));
            ++(*idx);
            if (node.type() == TTypeNodeType::FILE) {
                const auto& scalar_type = types.Get(*idx).scalar_type();
                data_types.push_back(create_data_type(
                        thrift_to_type(static_cast<TPrimitiveType::type>(scalar_type.type())),
                        field.contains_null(), 0, 0,
                        scalar_type.has_len() ? scalar_type.len() : -1));
            } else {
                data_types.push_back(create_data_type(types, idx, field.contains_null()));
            }
            names.push_back(field.name());
        }
        if (node.type() == TTypeNodeType::FILE) {
            nested = std::make_shared<DataTypeFile>(data_types, names);
        } else {
            nested = std::make_shared<DataTypeStruct>(data_types, names);
        }
        break;
    }
    case TTypeNodeType::VARIANT: {
        nested = std::make_shared<DataTypeVariantV2>(node.variant_max_subcolumns_count(),
                                                     node.variant_enable_doc_mode());
        break;
    }
    default:
        throw Exception(ErrorCode::INTERNAL_ERROR, "invalid TTypeNodeType: {}", (int)node.type());
    }
    if (nested && is_nullable) {
        return make_nullable(nested);
    }
    return nested;
}

DataTypePtr DataTypeFactory::create_data_type(const TTypeDesc& t) {
    return create_data_type(t, t.is_nullable);
}

DataTypePtr DataTypeFactory::create_data_type(const TTypeDesc& t, bool is_nullable) {
    DataTypePtr nested = nullptr;

    auto is_agg_state = false;
    if (t.types[0].type == TTypeNodeType::SCALAR) {
        DCHECK(t.types[0].__isset.scalar_type);
        const TScalarType& scalar_type = t.types[0].scalar_type;
        is_agg_state = thrift_to_type(scalar_type.type) == TYPE_AGG_STATE;
    }
    if (is_agg_state) {
        DCHECK(t.__isset.sub_types);
        DataTypes subTypes;
        for (auto sub : t.sub_types) {
            subTypes.push_back(create_data_type(sub, sub.is_nullable));
        }
        DCHECK(t.__isset.result_is_nullable);
        DCHECK(t.__isset.function_name);
        nested = std::make_shared<DataTypeAggState>(subTypes, t.result_is_nullable, t.function_name,
                                                    t.be_exec_version, nullptr);
        return is_nullable ? make_nullable(nested) : nested;
    } else {
        int idx = 0;
        nested = create_data_type(t.types, &idx, is_nullable);
        DCHECK_EQ(idx, t.types.size() - 1);
        return nested;
    }
}

} // namespace doris
