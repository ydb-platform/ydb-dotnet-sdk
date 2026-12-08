using System.Data.Common;

namespace Ydb.Sdk.Ado;

/// <summary>
/// Lightweight <see cref="DbColumn"/> implementation backed by <see cref="YdbDataReader"/> metadata.
/// </summary>
internal sealed class YdbDbColumn : DbColumn
{
    public YdbDbColumn(int ordinal, string name, System.Type fieldType, string dataTypeName)
    {
        ColumnOrdinal = ordinal;
        ColumnName = name;
        DataType = fieldType;
        DataTypeName = dataTypeName;
    }
}
