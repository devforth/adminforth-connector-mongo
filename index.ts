import dayjs from 'dayjs';
import { Decimal128, Double, Long, MongoClient, ObjectId } from 'mongodb';
import { IAdminForthDataSourceConnector, IAdminForthSingleFilter, IAdminForthAndOrFilter, AdminForthResource, IAggregationRule, IGroupByRule, IGroupByDateTrunc, IGroupByField, AdminForthResourceColumn } from 'adminforth';
import { afLogger, checkIfFieldIsInsideResourceColumns } from 'adminforth';
import { AdminForthDataTypes, AdminForthFilterOperators, AdminForthSortDirections, AdminForthBaseConnector } from 'adminforth';

const escapeRegex = (value: any) => {
    return value.replace(/[.*+?^${}()|[\]\\]/g, '\\$&'); // Escapes special characters
};
// a JS number rounds integers past 2^53, so text of such an integer becomes a 64-bit Long
const toInteger = (value: any) => {
    if (value instanceof Long) return value;
    const isLong = typeof value === 'string' && /^\s*-?\d+\s*$/.test(value) && !Number.isSafeInteger(+value)
        && BigInt.asIntN(64, BigInt(value)) === BigInt(value);
    return isLong ? Long.fromBigInt(BigInt(value)) : +value;
};
// a list has an integer past 2^53 as a Long, an older version saved it as text
const toListItems = (column: any, items: any[]) => column.isArray?.itemType !== AdminForthDataTypes.INTEGER ? items
    : items.flatMap((item) => toInteger(item) instanceof Long ? [item, toInteger(item)] : item);
// a stored double past 2^53 is listed rounded, so this text can mean that double too
const isListedDouble = (value: any) => toInteger(value) instanceof Long && String(+value) === String(value).trim();
// MongoDB compares a Decimal128 as a number, text it only compares with text
const toDecimal = (value: any) => {
    try {
        return Decimal128.fromString(String(value).trim());
    } catch {
        return value; // null, or more than the 34 digits a Decimal128 holds: such a number is stored as text
    }
};
const OBJECT_ID_TEXT_RE = /^[0-9a-f]{24}$/;
// JSON turns an ObjectId into this text, and MongoDB never finds an ObjectId by text
const isObjectIdText = (value: any) => typeof value === 'string' && OBJECT_ID_TEXT_RE.test(value);
const plainNumberFormat = new Intl.NumberFormat('en-US', { useGrouping: false, maximumFractionDigits: 100 });
function normalizeMongoValue(v: any) {
  if (v == null) {
    return v;
  }
  if (v instanceof Decimal128) {
    const text = v.toString(); // 0.0000001 comes as 1E-7
    return text.includes('E') ? plainNumberFormat.format(text as any) : text;
  }
  if (v instanceof Double) {
    return v.valueOf();
  }
  if (typeof v === "object" && v.$numberDecimal) {
    return String(v.$numberDecimal);
  }
  if (typeof v === "object" && v.$numberDouble) {
    return Number(v.$numberDouble);
  }
  return v;
}

// Expression with all keys and values of a JSON field as one text, each on a line of its own, so LIKE can search them.
// MongoDB has no recursion in expressions, values nested deeper than `depth` are left out
function jsonToText(input: string, depth = 5): any {
  const asText = { $convert: { input, to: 'string', onError: '', onNull: '' } };
  if (!depth) {
    return asText;
  }
  const item = `item${depth}`;
  const join = (list: any, text: any) => ({
    $reduce: { input: { $map: { input: list, as: item, in: text } }, initialValue: '', in: { $concat: ['$$value', '\n', '$$this'] } },
  });
  return { $switch: {
    branches: [
      { case: { $eq: [{ $type: input }, 'object'] }, then: join({ $objectToArray: input }, { $concat: [`$$${item}.k`, '\n', jsonToText(`$$${item}.v`, depth - 1)] }) },
      { case: { $isArray: [input] }, then: join(input, jsonToText(`$$${item}`, depth - 1)) },
    ],
    default: asText,
  } };
}

class MongoConnector extends AdminForthBaseConnector implements IAdminForthDataSourceConnector {
    supportsStrictFilters = true;

    private closed = false;

    async setupClient(url: any): Promise<void> {
        this.client = new MongoClient(url);
        (async () => {
            while (!this.closed) {
                try {
                    await this.client.connect();
                    this.client.on('error', (err: any) => {
                        afLogger.error(`Mongo error: ${err.message}`);
                    });
                    afLogger.info('Connected to Mongo');
                    return;
                } catch (e) {
                    afLogger.error(`Failed to connect to Mongo: ${e}`);
                    // after a failed first connect the driver never tries again and refuses every query
                    await new Promise((resolve) => { setTimeout(resolve, 5000).unref(); });
                }
            }
        })();
    }

    OperatorsMap = {
        [AdminForthFilterOperators.EQ]: (value: any) => ({ $eq: value }),
        [AdminForthFilterOperators.NE]: (value: any) => ({ $ne: value }),
        [AdminForthFilterOperators.GT]: (value: any) => ({ $gt: value }),
        [AdminForthFilterOperators.LT]: (value: any) => ({ $lt: value }),
        [AdminForthFilterOperators.GTE]: (value: any) => ({ $gte: value }),
        [AdminForthFilterOperators.LTE]: (value: any) => ({ $lte: value }),
        [AdminForthFilterOperators.LIKE]: (value: any) => ({ $regex: escapeRegex(value) }),
        [AdminForthFilterOperators.ILIKE]: (value: any) => ({ $regex: escapeRegex(value), $options: 'i' }),
        [AdminForthFilterOperators.IN]: (value: any) => ({ $in: value }),
        [AdminForthFilterOperators.NIN]: (value: any) => ({ $nin: value }),
        [AdminForthFilterOperators.AND]: (value: any) => ({ $and: value }),
        [AdminForthFilterOperators.OR]: (value: any) => ({ $or: value }),
        [AdminForthFilterOperators.IS_EMPTY]: () => null,
        [AdminForthFilterOperators.IS_NOT_EMPTY]: () => ({ $ne: null }),
    };

    SortDirectionsMap = {
        [AdminForthSortDirections.asc]: 1,
        [AdminForthSortDirections.desc]: -1,
    };
    async getAllTables(): Promise<Array<string>>{
        const db = this.client.db();
    
        const collections = await db.listCollections().toArray();
    
        return collections.map((col: any) => col.name);
    }

    async getAllColumnsInTable(collectionName: string): Promise<Array<{ name: string; type: string; isPrimaryKey?: boolean; sampleValue?: any; }>> {

        const sampleDocs = await this.client.db().collection(collectionName).find({}).sort({ _id: -1 }).limit(100).toArray();
      
        const fieldTypes = new Map<string, Set<string>>();
        const sampleValues = new Map<string, any>();

        function detectType(value: any): string {
          if (value === null || value === undefined) return 'string';
          if (typeof value === 'string') return 'string';
          if (typeof value === 'boolean') return 'boolean';
          if (typeof value === 'number') {
            return Number.isInteger(value) ? 'integer' : 'float';
          }
          if (value instanceof Date) return 'datetime';
          if (value && typeof value === 'object' && ('$numberDecimal' in value || value._bsontype === 'Decimal128')) return 'decimal';
          if (typeof value === 'object') return 'json';
          return 'string';
        }
      
        function addType(name: string, type: string) {
          if (!fieldTypes.has(name)) {
            fieldTypes.set(name, new Set());
          }
          fieldTypes.get(name)!.add(type);
        }
      
        function flattenObject(obj: any, prefix = '') {
          Object.entries(obj).forEach(([key, value]) => {
            const fullKey = prefix ? `${prefix}.${key}` : key;

            if (!fieldTypes.has(fullKey)) {
              fieldTypes.set(fullKey, new Set());
              sampleValues.set(fullKey, value);
            }
      
            if (value instanceof Buffer) {
              addType(fullKey, 'json');
              return;
            }
            if (value instanceof ObjectId) {
              addType(fullKey, 'string');
              return;
            }
            if (
                value &&
                typeof value === 'object' &&
                ('$numberDecimal' in value || (value as any)._bsontype === 'Decimal128')
              ) {
              addType(fullKey, 'decimal');
              return;
            }
      
            if (
              value && 
              typeof value === 'object' && 
              !Array.isArray(value) && 
              !(value instanceof Date)
            ) {
              addType(fullKey, 'json');
              return
            }
        
            addType(fullKey, detectType(value));
          });
        }
      
        for (const doc of sampleDocs) {
          flattenObject(doc);
        }
      
        return Array.from(fieldTypes.entries()).map(([name, types]) => {
            const primaryKey = name === '_id';
        
            const priority = ['datetime', 'date', 'decimal', 'float', 'integer', 'boolean', 'json', 'string'];
        
            const matched = priority.find(t => types.has(t)) || 'string';
        
            const typeMap: Record<string, AdminForthDataTypes> = {
                string: AdminForthDataTypes.STRING,
                integer: AdminForthDataTypes.INTEGER,
                float: AdminForthDataTypes.FLOAT,
                boolean: AdminForthDataTypes.BOOLEAN,
                datetime: AdminForthDataTypes.DATETIME,
                date: AdminForthDataTypes.DATE,
                json: AdminForthDataTypes.JSON,
                decimal: AdminForthDataTypes.DECIMAL,
            };
            return {
                name,
                type: typeMap[matched] ?? AdminForthDataTypes.STRING,
                ...(primaryKey ? { isPrimaryKey: true } : {}),
                sampleValue: sampleValues.get(name),
            };
        });
    }
      
    
    async isDatabaseEmpty(): Promise<boolean> {
        const collections = await this.client.db().listCollections({}, { nameOnly: true }).toArray();
        return collections.every((collection: { name: string }) => collection.name.startsWith('system.'));
    }

    async discoverFields(resource: any) {
        return resource.columns.filter((col: any) => !col.virtual).reduce((acc: any, col: any) => {
            if (!col.type) {
                throw new Error(`Type is not defined for column ${col.name} in resource ${resource.table}`);
            }

            acc[col.name] = {
                name: col.name,
                type: col.type,
                primaryKey: col.primaryKey,
                virtual: col.virtual,
                _underlineType: col._underlineType,
            };
            return acc;
        }, {});
    }

    getPrimaryKey(resource: any) {
        for (const col of resource.dataSourceColumns) {
            if (col.primaryKey) {
                return col.name;
            }
        }
    }

    getFieldValue(field: any, value: any) {
        if (field.type == AdminForthDataTypes.DATETIME) {
            if (!value) {
                return null;
            }
            return dayjs(new Date(value)).isValid() ? dayjs(new Date(value)).toISOString() : null;

        } else if (field.type == AdminForthDataTypes.DATE) {
            if (!value) {
                return null;
            }
            return dayjs(new Date(value)).isValid() ? dayjs(new Date(value)).toISOString().split('T')[0] : null;

        } else if (field.type == AdminForthDataTypes.BOOLEAN) {
          return value === null ? null : !!value;
        } else if (field.type == AdminForthDataTypes.DECIMAL) {
            if (value === null || value === undefined) {
                return null;
            }
            return String(normalizeMongoValue(value));
        } else if (field.type == AdminForthDataTypes.INTEGER) {
            return value instanceof Long ? value.toString() : value;
        } else if (field.isArray?.enabled && Array.isArray(value)) {
            return value.map((item) => item instanceof Long ? item.toString() : item);
        } else if (field.primaryKey && value instanceof ObjectId) {
            return value.toString(); // record ids are text everywhere in AdminForth, plugins save them in other databases
        }

        return value;
    }

    validateAndSetFieldValue(field: any, value: any) {
        return super.validateAndSetFieldValue(field, field.type === AdminForthDataTypes.INTEGER && value instanceof Long ? value.toString() : value);
    }

    // older cores make a JS number of the id here, which rounds it past 2^53
    castRecordIdPart(_column: any, value: any) {
        return value;
    }

    setFieldValue(field: any, value: any) {
        if (value === undefined) return undefined;
        if (value === null) return null;

        if (field.type === AdminForthDataTypes.DATETIME) {
            if (value === "" || value === null) {
                return null;
            }
            return dayjs(value).isValid() ? dayjs(value).toDate() : null;
        }

        if (field.type === AdminForthDataTypes.INTEGER) {
            if (value === "" || value === null) {
                return null;
            }
            const integer = typeof value === 'string' ? toInteger(value) : value;
            return integer instanceof Long ? integer : Number.isFinite(integer) ? Math.trunc(integer) : null;
        }

        if (field.type === AdminForthDataTypes.FLOAT) {
            if (value === "" || value === null) {
                return null;
            }
            return Number.isFinite(value) ? value : null;
        }

        if (field.type === AdminForthDataTypes.DECIMAL) {
            if (value === "" || value === null) {
                return null;
            }
            return toDecimal(value);
        }

        if (field.isArray?.enabled && field.isArray.itemType === AdminForthDataTypes.INTEGER && Array.isArray(value)) {
            return value.map((item) => {
                const integer = toInteger(item);
                return integer instanceof Long ? integer : item;
            });
        }

        return value;
    }

    // the same value can be stored in another type: eq and in find both forms, ne and nin leave both out
    private withOtherForm(operator: any, query: any, otherForm: any) {
        if ([AdminForthFilterOperators.EQ, AdminForthFilterOperators.IN].includes(operator)) {
            return { $or: [query, otherForm] };
        }
        if ([AdminForthFilterOperators.NE, AdminForthFilterOperators.NIN].includes(operator)) {
            return { $and: [query, { $nor: [otherForm] }] };
        }
        return query;
    }

    getStrictFilterQuery(resource: AdminForthResource, filter: IAdminForthSingleFilter | IAdminForthAndOrFilter): any {
        const { INTEGER, FLOAT, DECIMAL } = AdminForthDataTypes;
        // not `this.getFilterQuery`: an override of it in a subclass would start here again
        const single = ({ name }: AdminForthResourceColumn, operator: any, value: any) => MongoConnector.prototype.getFilterQuery.call(this, resource, { field: name, operator, value }, false);
        const isEmpty = ({ name, isArray }: AdminForthResourceColumn): any =>
            // { $eq: null } also finds lists which have null as an item
            ({ [name]: isArray?.enabled ? { $eq: null, $not: { $type: 'array' } } : { $eq: null } });
        const like = ($options: string) => ({ name, type, isArray }: AdminForthResourceColumn, value: any): any => {
            const $regex = escapeRegex(String(value));
            if (type === AdminForthDataTypes.JSON && !isArray?.enabled) {
                return { $expr: { $regexMatch: { input: jsonToText(`$${name}`), regex: $regex, options: $options } } };
            }
            return [INTEGER, FLOAT, DECIMAL].includes(type as any)
                ? { $expr: { $regexMatch: { input: { $toString: `$${name}` }, regex: $regex, options: $options } } }
                : { [name]: { $regex, $options } };
        };

        return this.walkFilter<any>(filter, resource, {
            and: (children) => children.length ? { $and: children } : {},
            or: (children) => children.length ? { $or: children } : { $expr: false },
            compare: single,
            compareFields: ({ name }, operator, { name: rightName }) => {
                const [left, right] = [name, rightName].map((field) => ({ $ifNull: [`$${field}`, null] }));
                const compared = { [`$${operator}`]: [left, right] };
                return { $expr: operator === AdminForthFilterOperators.NE ? compared : { $and: [compared, { $ne: [left, null] }, { $ne: [right, null] }] } };
            },
            in: (column, values) => single(column, AdminForthFilterOperators.IN, values),
            nin: (column, values) => single(column, AdminForthFilterOperators.NIN, values),
            like: like(''),
            ilike: like('i'),
            isEmpty,
            isNotEmpty: (column) => ({ $nor: [isEmpty(column)] }),
            rawNoSql: (query) => query,
        });
    }

    getFilterQuery(resource: AdminForthResource, filter: IAdminForthSingleFilter | IAdminForthAndOrFilter, strict = this.strictFilters): any {
        if (strict) {
            return this.getStrictFilterQuery(resource, filter);
        }

        // accept raw NoSQL filters for MongoDB
        if ((filter as IAdminForthSingleFilter).insecureRawNoSQL !== undefined) {
            return (filter as IAdminForthSingleFilter).insecureRawNoSQL;
        }

        // explicitly ignore raw SQL filters for MongoDB
        if ((filter as IAdminForthSingleFilter).insecureRawSQL !== undefined) {
            afLogger.warn(`⚠️  Ignoring insecureRawSQL filter for MongoDB:, ${(filter as IAdminForthSingleFilter).insecureRawSQL}`);
            return {};
        }

        if ((filter as IAdminForthSingleFilter).field) {
            const { field, operator, value, rightField } = filter as any;
            const isTextSearch = !rightField && (operator === AdminForthFilterOperators.LIKE || operator === AdminForthFilterOperators.ILIKE);
            if (isTextSearch && resource.dataSourceColumns.some((col) => col.name === field && col.type === AdminForthDataTypes.JSON && !col.isArray?.enabled)) {
                return { $expr: { $regexMatch: {
                    input: jsonToText(`$${field}`),
                    regex: escapeRegex(String(value)),
                    options: operator === AdminForthFilterOperators.ILIKE ? 'i' : '',
                } } };
            }
            // Field-to-field comparisons via $expr
            if ((filter as IAdminForthSingleFilter).rightField) {
                const left = `$${(filter as IAdminForthSingleFilter).field}`;
                const right = `$${(filter as IAdminForthSingleFilter).rightField}`;
                const op = (filter as IAdminForthSingleFilter).operator;
                const exprOpMap = {
                    [AdminForthFilterOperators.GT]: '$gt',
                    [AdminForthFilterOperators.GTE]: '$gte',
                    [AdminForthFilterOperators.LT]: '$lt',
                    [AdminForthFilterOperators.LTE]: '$lte',
                    [AdminForthFilterOperators.EQ]: '$eq',
                    [AdminForthFilterOperators.NE]: '$ne',
                } as const;
                const mongoExprOp = (exprOpMap as any)[op as any] as any;
                if (!mongoExprOp) {
                    // For unsupported ops with rightField, return empty condition
                    return {};
                }
                return { $expr: { [mongoExprOp]: [left, right] } };
            }
            const column = resource.dataSourceColumns.find((col) => col.name === (filter as IAdminForthSingleFilter).field);
            const filterValue = (filter as IAdminForthSingleFilter).value;
            if (column?.type === AdminForthDataTypes.DECIMAL) {
                const operator = filter.operator as any;
                const query = (convert: (v: any) => any) => ({
                    [column.name]: (this.OperatorsMap as any)[operator](Array.isArray(filterValue) ? filterValue.map(convert) : convert(filterValue)),
                });
                // other programs can store the number as a double, and for MongoDB the double 0.1 is a bit more than the decimal 0.1
                const forms = [query(toDecimal), query((v) => v === null ? null : +v)];
                const takesEitherForm = [
                    AdminForthFilterOperators.EQ, AdminForthFilterOperators.IN, AdminForthFilterOperators.GTE, AdminForthFilterOperators.LTE,
                ].includes(operator);
                return takesEitherForm ? { $or: forms } : { $and: forms };
            }
            if (column && [AdminForthDataTypes.INTEGER, AdminForthDataTypes.FLOAT].includes(column.type as any)) {
                const convert = (v: any) => column.type === AdminForthDataTypes.INTEGER ? toInteger(v) : +v;
                // Handle array values for IN/NIN operators
                const convertedValue = Array.isArray(filterValue) 
                    ? filterValue.map(convert)
                    : convert(filterValue);
                const query = { [column.name]: ((this.OperatorsMap as any)[filter.operator as any] as any)(convertedValue) };
                const doubles = column.type === AdminForthDataTypes.INTEGER ? [filterValue].flat().filter(isListedDouble).map(Number) : [];
                // the type keeps out a Long with the same value as the double
                return doubles.length ? this.withOtherForm(filter.operator, query, { [column.name]: { $in: doubles, $type: 'double' } }) : query;
            }
            const { EQ, NE, IN, NIN, GT, GTE, LT, LTE } = AdminForthFilterOperators;
            const query = (value: any) => ({ [field]: (this.OperatorsMap as any)[operator](value) });
            const isList = [IN, NIN].includes(operator);
            const listed = isList && column?.isArray?.enabled ? toListItems(column, filterValue) : filterValue;
            const values = isList ? listed : [listed];
            const objectIds = values.filter(isObjectIdText).map((id: string) => new ObjectId(id));
            // one list and not $or, with which MongoDB sorts all matches itself instead of reading them from the index
            if (objectIds.length && [EQ, IN].includes(operator)) {
                return { [field]: { $in: [...values, ...objectIds] } };
            }
            if (objectIds.length && [NE, NIN].includes(operator)) {
                return { [field]: { $nin: [...values, ...objectIds] } };
            }
            if (objectIds.length && [GT, GTE, LT, LTE].includes(operator) && (column?.primaryKey || column?.foreignResource)) {
                return { $or: [query(filterValue), query(objectIds[0])] };
            }
            return query(listed);
        }

        // filter is a AndOr filter
        return ((this.OperatorsMap as any)[filter.operator as any] as any)((filter as IAdminForthAndOrFilter).subFilters
            // mongodb should ignore raw SQL, but allow raw NoSQL
            .filter((f) => (f as IAdminForthSingleFilter).insecureRawSQL === undefined)
            .map((f) => this.getFilterQuery(resource, f)));
    }

    async getAggregateWithOriginalTypes({ resource, filters, aggregations, groupBy }: {
        resource: AdminForthResource;
        filters: IAdminForthAndOrFilter;
        aggregations: { [alias: string]: IAggregationRule };
        groupBy?: IGroupByRule | IGroupByRule[];
    }): Promise<Array<{ group?: string, [key: string]: any }>> {

        const collection = this.client.db().collection(resource.table);

        const match = filters?.subFilters?.length || (filters && this.strictFilters) ? this.getFilterQuery(resource, filters) : {};

        const groupByRules = this.normalizeGroupByRules(groupBy);
        let groupId: any = null;
        if (groupByRules.length) {
            groupId = {};
        }
        for (const [index, groupByRule] of groupByRules.entries()) {
            const alias = this.getGroupByResultAlias(groupByRule, index, groupByRules.length);
            if (groupByRule.type === 'field') {
                const g = groupByRule as IGroupByField;
                groupId[alias] = `$${g.field}`;
                continue;
            }
            const g = groupByRule as IGroupByDateTrunc;
            // the connector stores a DATE as text, which is the same day in every time zone
            const isDate = resource.dataSourceColumns.find((c) => c.name === g.field)?.type === AdminForthDataTypes.DATE;
            const zone = g.timezone ?? 'UTC';
            const tz = isDate ? { $cond: [{ $eq: [{ $type: `$${g.field}` }, 'date'] }, zone, 'UTC'] } : zone;
            const dateTruncSpec: any = { 
                date: isDate ? { $convert: { input: `$${g.field}`, to: 'date', onError: null } } : `$${g.field}`,
                unit: g.truncation, 
                timezone: tz,
            };
            if (g.truncation === 'week') {
                dateTruncSpec.startOfWeek = 'Mon';
            }
            groupId[alias] = { $dateToString: { format: '%Y-%m-%d', date: { $dateTrunc: dateTruncSpec }, timezone: tz } };
        }

        const groupStage: Record<string, any> = {
            _id: groupId,
        };

        for (const [alias, rule] of Object.entries(aggregations)) {
            switch (rule.operation) {
                case 'count': groupStage[alias] = { $sum: 1 }; break;
                case 'count_distinct': groupStage[alias] = { $addToSet: `$${rule.field}` }; break;
                case 'sum': groupStage[alias] = { $sum: { $toDouble: `$${rule.field}` } }; break;
                case 'avg': groupStage[alias] = { $avg: { $toDouble: `$${rule.field}` } }; break;
                case 'min': groupStage[alias] = { $min: { $toDouble: `$${rule.field}` } }; break;
                case 'max': groupStage[alias] = { $max: { $toDouble: `$${rule.field}` } }; break;
                case 'median': groupStage[alias] = { $push: { $toDouble: `$${rule.field}` } }; break;
            }
        }

        const pipeline: any[] = [];

        if (Object.keys(match).length) {
            pipeline.push({ $match: match });
        }

        pipeline.push({ $group: groupStage });
        pipeline.push({ $sort: { _id: 1 } });

        
        pipeline.push({
            $project: {
                _id: 0,
                ...Object.fromEntries(groupByRules.map((groupByRule, index) => {
                    const alias = this.getGroupByResultAlias(groupByRule, index, groupByRules.length);
                    return [alias, `$_id.${alias}`];
                })),
                ...Object.fromEntries(
                    Object.keys(groupStage)
                        .filter(k => k !== '_id')
                        .map(k => [k, aggregations[k]?.operation === 'count_distinct' ? { $size: { $setDifference: [`$${k}`, [null]] } } : `$${k}`])
                ),
            },
        });

        const calculateMedian = (arr: any[]) => {
            if (!Array.isArray(arr) || arr.length === 0) return null;
            const sorted = [...arr].sort((a, b) => a - b);
            const mid = Math.floor(sorted.length / 2);
            return sorted.length % 2 === 0 
                ? (sorted[mid - 1] + sorted[mid]) / 2 
                : sorted[mid];
        };

        const result = await collection.aggregate(pipeline).toArray();

        const medianAliases = Object.keys(aggregations).filter(
            alias => aggregations[alias].operation === 'median'
        );

        const groupAliases = Object.keys(groupId ?? {});

        return result.map((row: any) => {
            groupAliases.forEach(alias => {
                row[alias] = normalizeMongoValue(row[alias]);
            });
            medianAliases.forEach(alias => {
                row[alias] = calculateMedian(row[alias].filter((v: any) => v != null && Number.isFinite(+v)));
            });
            return row;
        });
    }
    
    async getDataWithOriginalTypes({ resource, limit, offset, sort, filters, columns }:
        { 
            resource: AdminForthResource, 
            limit: number, 
            offset: number, 
            sort: { field: string, direction: AdminForthSortDirections }[], 
            filters: IAdminForthAndOrFilter,
            columns?: Array<{ name: string }>,
        }
    ): Promise<any[]> {


        if (sort.some(s => !checkIfFieldIsInsideResourceColumns(s.field, resource))) {
            throw new Error(`Invalid sort field: ${sort.find(s => !checkIfFieldIsInsideResourceColumns(s.field, resource))?.field}`);
        }
        // const columns = resource.dataSourceColumns.filter(c=> !c.virtual).map((col) => col.name).join(', ');
        const tableName = resource.table;


        const collection = this.client.db().collection(tableName);
        const query = filters.subFilters.length || this.strictFilters ? this.getFilterQuery(resource, filters) : {};

        const sortArray: any[] = sort.map((s) => {
            return [s.field, this.SortDirectionsMap[s.direction]];
        });

        const projection = columns
            ? Object.fromEntries(columns.map((col) => [col.name, 1]))
            : undefined;

        const result = await collection.find(query, projection ? { projection } : undefined)
            .sort(sortArray)
            .skip(offset)
            .limit(limit)
            .toArray();

        return result
    }

    async getCount({ resource, filters }: { 
        resource: AdminForthResource,
        filters: IAdminForthAndOrFilter,
    }): Promise<number> {
        let normalizedFilters = filters;

        if (filters) {
            // validate and normalize in case this method is called from dataAPI
            const filterValidation = this.validateAndNormalizeFilters(filters, resource);
            if (!filterValidation.ok) {
                throw new Error(filterValidation.error);
            }
            normalizedFilters = filterValidation.normalizedFilters as IAdminForthAndOrFilter;
        }
        const collection = this.client.db().collection(resource.table);
        const query = normalizedFilters.subFilters.length || this.strictFilters ? this.getFilterQuery(resource, normalizedFilters) : {};
        return await collection.countDocuments(query);
    }

    async getMinMaxForColumnsWithOriginalTypes({ resource, columns }: any) {
        const tableName = resource.table;
        const collection = this.client.db().collection(tableName);
        const result: Record<string, { min: any; max: any }> = {};

        for (const column of columns) {
            const [doc] = await collection
            .aggregate([
                { $group: { _id: null, min: { $min: `$${column.name}` }, max: { $max: `$${column.name}` } } },
                { $project: { _id: 0, min: 1, max: 1 } },
            ])
            .toArray();

            result[column.name] = {
            min: normalizeMongoValue(doc?.min),
            max: normalizeMongoValue(doc?.max),
            };
        }
        return result;
    }

    async createRecordOriginalValues({ resource, record }: any): Promise<string> {
        const tableName = resource.table;
        const collection = this.client.db().collection(tableName);
        const columns = Object.keys(record);

        const knownColumns = new Set(resource.dataSourceColumns.map((col: AdminForthResourceColumn) => col.name));
        const unknownColumn = columns.find((colName) => !knownColumns.has(colName));
        if (unknownColumn) {
            throw new Error(`Invalid column name: ${unknownColumn}`);
        }
        
        const newRecord: any = {};
        for (const colName of columns) {
            newRecord[colName] = record[colName];
        }
        const ret = await collection.insertOne(newRecord);
        return ret.insertedId;
    }

    // ids come as text, and MongoDB never finds a number or an ObjectId by text
    private idForms(resource: any, id: any): any[] {
        const { type } = resource.dataSourceColumns.find((col: any) => col.primaryKey);
        const textForms = isObjectIdText(id) ? [id, new ObjectId(id)] : [id];
        if (typeof id !== 'string' || !id.trim() || Number.isNaN(+id)) {
            return textForms;
        }
        if (type === AdminForthDataTypes.INTEGER) {
            return [toInteger(id), ...(isListedDouble(id) ? [{ $eq: +id, $type: 'double' }] : []), id];
        }
        if (type === AdminForthDataTypes.FLOAT) {
            return [+id, id];
        }
        if (type === AdminForthDataTypes.DECIMAL) {
            const double = String(+id) === id.trim() ? [+id] : [];
            return [toDecimal(id), ...double, id];
        }
        return textForms;
    }

    async updateRecordOriginalValues({ resource, recordId, newValues }: any) {
        const collection = this.client.db().collection(resource.table);
        const pk = this.getPrimaryKey(resource);
        const idFields = Object.keys(newValues).filter((name) => [newValues[name]].flat().some(isObjectIdText));
        const isStoredAsObjectId = (value: any) => [value].flat().some((item) => item instanceof ObjectId);
        const toObjectId = (value: any): any => Array.isArray(value) ? value.map(toObjectId) : isObjectIdText(value) ? new ObjectId(value as string) : value;
        // one value at a time, a sharded collection refuses $in here
        for (const id of this.idForms(resource, recordId)) {
            // the panel sends every id as text, a stored ObjectId must stay an ObjectId
            const stored = idFields.length ? await collection.findOne({ [pk]: id }, { projection: Object.fromEntries(idFields.map((name) => [name, 1])) }) : null;
            const objectIds = idFields.filter((name) => isStoredAsObjectId(stored?.[name])).map((name) => [name, toObjectId(newValues[name])]);
            const res = await collection.updateOne({ [pk]: id }, { $set: { ...newValues, ...Object.fromEntries(objectIds) } });
            if (res.matchedCount > 0) {
                return;
            }
        }
    }

    async deleteRecord({ resource, recordId }: any): Promise<boolean> {
        const collection = this.client.db().collection(resource.table);
        for (const id of this.idForms(resource, recordId)) {
            const res = await collection.deleteOne({ [this.getPrimaryKey(resource)]: id });
            if (res.deletedCount > 0) {
                return true;
            }
        }
        return false;
    }

    async deleteMany({ resource, recordIds }: { resource: AdminForthResource; recordIds: string[] }): Promise<number> {
        if (!recordIds || recordIds.length === 0) {
            return 0;
        }
        const collection = this.client.db().collection(resource.table);
        const { type } = (resource.dataSourceColumns as any[]).find((col) => col.primaryKey);
        // these ids come from a list, where only a Long, a Decimal128 or an ObjectId turns into text
        const ids = recordIds.flatMap((id) => this.idForms(resource, id).filter((form) => type === AdminForthDataTypes.DECIMAL || form === id || form instanceof Long || form instanceof ObjectId));
        const res = await collection.deleteMany({[this.getPrimaryKey(resource)]: { $in: ids }});
        return res.deletedCount ?? 0;
    }

    async close() {
        this.closed = true;
        await this.client.close()
    }
}

export default MongoConnector;
