using System.Data.Common;
using Ydb.Sdk.Ado.YdbType;

namespace Ydb.Sdk.Ado;

/// <summary>
/// Provides schema information about a column of the <see cref="YdbDataReader"/> result set.
/// </summary>
public sealed class YdbDbColumn : DbColumn
{
    internal YdbDbColumn(int ordinal, string name, System.Type dataType, string dataTypeName, Type type)
    {
        ColumnOrdinal = ordinal;
        ColumnName = name;
        DataType = dataType;
        DataTypeName = dataTypeName;
        AllowDBNull = type.TypeCase is Type.TypeOneofCase.OptionalType or Type.TypeOneofCase.NullType;

        if (type.TypeCase == Type.TypeOneofCase.OptionalType)
        {
            type = type.OptionalType.Item;
        }

        switch (type.TypeCase)
        {
            case Type.TypeOneofCase.DecimalType:
                YdbDbType = YdbType.YdbDbType.Decimal;
                NumericPrecision = (int)type.DecimalType.Precision;
                NumericScale = (int)type.DecimalType.Scale;
                break;
            case Type.TypeOneofCase.TypeId:
                YdbDbType = type.TypeId.ToYdbDbType();
                break;
        }
    }

    /// <summary>
    /// The <see cref="YdbType.YdbDbType"/> value for this column's type,
    /// or <c>null</c> if the column type has no corresponding <see cref="YdbType.YdbDbType"/> value.
    /// </summary>
    public YdbDbType? YdbDbType { get; }

    /// <inheritdoc />
    public override object? this[string propertyName] =>
        propertyName == nameof(YdbDbType) ? YdbDbType : base[propertyName];
}
