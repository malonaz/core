package pbcobra

import (
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/huandu/xstrings"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/genproto/googleapis/type/decimal"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/malonaz/core/go/pbutil"
	"github.com/malonaz/core/go/pbutil/pbreflection"
)

const (
	defaultMaxDepth = 10

	annotationKeyService = "pbcobra.service"
	annotationKeyMethod  = "pbcobra.method"

	// flagJSON and flagJSONFile take the whole request as JSON: what flags cannot spell (a map of
	// messages), and a file a script or an agent writes, runs and corrects.
	flagJSON     = "json"
	flagJSONFile = "json-file"
)

var (
	timestampFullName = (&timestamppb.Timestamp{}).ProtoReflect().Descriptor().FullName()
	decimalFullName   = (&decimal.Decimal{}).ProtoReflect().Descriptor().FullName()
	durationFullName  = (&durationpb.Duration{}).ProtoReflect().Descriptor().FullName()
	fieldMaskFullName = (&fieldmaskpb.FieldMask{}).ProtoReflect().Descriptor().FullName()

	patternSegmentRegexp = regexp.MustCompile(`\{[^}]+\}`)

	defaultResponseHandler = func(m proto.Message) error {
		bytes, err := pbutil.JSONMarshalPretty(m)
		if err != nil {
			return err
		}
		fmt.Println(string(bytes))
		return nil
	}

	defaultErrorHandler = func(err error) error {
		return err
	}
)

type ResponseHandler func(proto.Message) error
type ErrorHandler func(error) error

type CommandBuilder struct {
	schema          *pbreflection.Schema
	invoker         *pbreflection.MethodInvoker
	responseHandler ResponseHandler
	errorHandler    ErrorHandler
	maxDepth        int
}

func NewCommandBuilder(schema *pbreflection.Schema, invoker *pbreflection.MethodInvoker) *CommandBuilder {
	return &CommandBuilder{
		schema:          schema,
		invoker:         invoker,
		maxDepth:        defaultMaxDepth,
		responseHandler: defaultResponseHandler,
		errorHandler:    defaultErrorHandler,
	}
}

func (b *CommandBuilder) WithResponseHandler(responseHandler ResponseHandler) *CommandBuilder {
	b.responseHandler = responseHandler
	return b
}

func (b *CommandBuilder) WithErrorHandler(errorHandler ErrorHandler) *CommandBuilder {
	b.errorHandler = errorHandler
	return b
}

func (b *CommandBuilder) WithMaxDepth(maxDepth int) *CommandBuilder {
	b.maxDepth = maxDepth
	return b
}

// AddCommands adds a command per service to root, with a command per method. Only the method
// command args resolve to gets its flags and documentation: building every method's costs far more
// than an invocation, which runs, helps or completes one method, needs. args are the arguments root
// will execute with. It installs cobra's default help command on root, to resolve `help <command>`.
func (b *CommandBuilder) AddCommands(root *cobra.Command, args []string) error {
	methodCmdToComplete := map[*cobra.Command]func() error{}
	for serviceDescriptor := range b.schema.Services {
		cmd := b.newServiceCommand(serviceDescriptor)
		b.addMethodCommands(cmd, serviceDescriptor, methodCmdToComplete)
		root.AddCommand(cmd)
	}

	// Shell completion and `help` name the command after a word of their own.
	if len(args) > 0 && (args[0] == cobra.ShellCompRequestCmd || args[0] == cobra.ShellCompNoDescRequestCmd) {
		args = args[1:]
	}
	root.InitDefaultHelpCmd()
	// cobra reports what args fail to resolve when it executes them.
	cmd, rest, _ := root.Find(args)
	if cmd.Name() == "help" && cmd.Parent() == root {
		cmd, _, _ = root.Find(rest)
	}
	complete, ok := methodCmdToComplete[cmd]
	if !ok {
		return nil
	}
	return complete()
}

func (b *CommandBuilder) newServiceCommand(serviceDescriptor protoreflect.ServiceDescriptor) *cobra.Command {
	return &cobra.Command{
		Use:   xstrings.ToKebabCase(string(serviceDescriptor.Name())),
		Short: b.schema.GetComment(serviceDescriptor.FullName(), pbreflection.CommentStyleFirstLine),
		Long:  b.schema.GetComment(serviceDescriptor.FullName(), pbreflection.CommentStyleMultiline),
		Annotations: map[string]string{
			annotationKeyService: string(serviceDescriptor.FullName()),
		},
	}
}

// addMethodCommands adds the service's method commands, without their documentation and flags.
func (b *CommandBuilder) addMethodCommands(cmd *cobra.Command, serviceDescriptor protoreflect.ServiceDescriptor, methodCmdToComplete map[*cobra.Command]func() error) {
	methods := serviceDescriptor.Methods()
	for i := 0; i < methods.Len(); i++ {
		methodDescriptor := methods.Get(i)
		methodCmd := &cobra.Command{
			Use:   xstrings.ToKebabCase(string(methodDescriptor.Name())),
			Short: b.schema.GetComment(methodDescriptor.FullName(), pbreflection.CommentStyleFirstLine),
			Args:  cobra.NoArgs,
			Annotations: map[string]string{
				annotationKeyService: string(serviceDescriptor.FullName()),
				annotationKeyMethod:  string(methodDescriptor.FullName()),
			},
			ValidArgsFunction: func(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
				return nil, cobra.ShellCompDirectiveNoFileComp
			},
			RunE: func(cmd *cobra.Command, args []string) error {
				if err := b.invokeMethod(cmd, methodDescriptor); err != nil {
					return b.errorHandler(err)
				}
				return nil
			},
		}
		methodCmdToComplete[methodCmd] = func() error {
			if err := b.completeMethodCommand(methodCmd, methodDescriptor); err != nil {
				return fmt.Errorf("build command for method %q: %w", methodDescriptor.FullName(), err)
			}
			return nil
		}
		cmd.AddCommand(methodCmd)
	}
}

// completeMethodCommand gives a method command its documentation and flags.
func (b *CommandBuilder) completeMethodCommand(cmd *cobra.Command, methodDescriptor protoreflect.MethodDescriptor) error {
	standardMethodType, err := b.schema.GetStandardMethodType(methodDescriptor.FullName())
	if err != nil {
		return fmt.Errorf("getting standard method type %q: %v", methodDescriptor.FullName(), err)
	}

	longDesc := b.schema.GetComment(methodDescriptor.FullName(), pbreflection.CommentStyleMultiline)
	if responseDoc := b.formatResponseDoc(methodDescriptor.Output()); responseDoc != "" {
		if longDesc != "" {
			longDesc += "\n\n"
		}
		longDesc += responseDoc
	}

	cmd.Long = longDesc

	methodName := string(methodDescriptor.Name())
	fields := methodDescriptor.Input().Fields()
	for i := 0; i < fields.Len(); i++ {
		if err := b.addFlagWithPrefix(cmd, standardMethodType, fields.Get(i), "", 0, methodName); err != nil {
			return fmt.Errorf("adding flag for field %q: %w", fields.Get(i).FullName(), err)
		}
	}
	addJSONFlags(cmd)
	return nil
}

// addJSONFlags lets the request be given whole as JSON, beside or instead of its flags.
func addJSONFlags(cmd *cobra.Command) {
	cmd.Flags().String(flagJSON, "", "The request as JSON (protojson: snake_case or lowerCamelCase field names, enums by name). Flags set beside it override its fields.")
	cmd.Flags().String(flagJSONFile, "", "A file holding the request as JSON, as --json takes it; - reads stdin.")
	cmd.MarkFlagsMutuallyExclusive(flagJSON, flagJSONFile)
	// Runs before cobra checks the required flags: the JSON request stands in for them.
	cmd.PreRunE = func(cmd *cobra.Command, args []string) error {
		if cmd.Flags().Changed(flagJSON) || cmd.Flags().Changed(flagJSONFile) {
			cmd.Flags().VisitAll(func(flag *pflag.Flag) {
				delete(flag.Annotations, cobra.BashCompOneRequiredFlag)
			})
		}
		return nil
	}
}

// readJSONRequest fills request from --json or --json-file, if either is set. Unknown fields are
// refused, so a misspelled name fails the call instead of being dropped.
func readJSONRequest(cmd *cobra.Command, request proto.Message) error {
	var bytes []byte
	switch {
	case cmd.Flags().Changed(flagJSON):
		value, err := cmd.Flags().GetString(flagJSON)
		if err != nil {
			return err
		}
		bytes = []byte(value)
	case cmd.Flags().Changed(flagJSONFile):
		path, err := cmd.Flags().GetString(flagJSONFile)
		if err != nil {
			return err
		}
		if path == "-" {
			bytes, err = io.ReadAll(cmd.InOrStdin())
		} else {
			bytes, err = os.ReadFile(path)
		}
		if err != nil {
			return fmt.Errorf("reading --%s: %w", flagJSONFile, err)
		}
	default:
		return nil
	}
	if err := pbutil.JSONUnmarshalStrict(bytes, request); err != nil {
		return fmt.Errorf("parsing the JSON request as %s: %w", request.ProtoReflect().Descriptor().FullName(), err)
	}
	return nil
}

func (b *CommandBuilder) formatResponseDoc(msg protoreflect.MessageDescriptor) string {
	var sb strings.Builder
	sb.WriteString("Response:\n")
	b.formatMessageFields(&sb, msg, "  ", []protoreflect.FullName{msg.FullName()})
	return sb.String()
}

// formatMessageFields documents the message's fields, expanding message fields except into a message
// already being expanded: a recursive message's branches would multiply up to maxDepth (72 MB for an
// AI engine method).
func (b *CommandBuilder) formatMessageFields(sb *strings.Builder, msg protoreflect.MessageDescriptor, indent string, expanding []protoreflect.FullName) {
	if len(expanding) > b.maxDepth+1 {
		return
	}
	fields := msg.Fields()
	for i := 0; i < fields.Len(); i++ {
		field := fields.Get(i)
		fieldName := string(field.Name())
		fieldType := b.fieldTypeName(field)
		comment := b.schema.GetComment(field.FullName(), pbreflection.CommentStyleSingleLine)

		if comment != "" {
			fmt.Fprintf(sb, "%s%s (%s): %s\n", indent, fieldName, fieldType, comment)
		} else {
			fmt.Fprintf(sb, "%s%s (%s)\n", indent, fieldName, fieldType)
		}

		if field.Kind() == protoreflect.MessageKind && !field.IsList() && !field.IsMap() {
			switch name := field.Message().FullName(); {
			case name == timestampFullName, name == durationFullName, name == fieldMaskFullName, slices.Contains(expanding, name):
			default:
				b.formatMessageFields(sb, field.Message(), indent+"  ", append(expanding, name))
			}
		}
	}
}

func (b *CommandBuilder) fieldTypeName(field protoreflect.FieldDescriptor) string {
	var typeName string
	switch field.Kind() {
	case protoreflect.MessageKind:
		typeName = string(field.Message().Name())
	case protoreflect.EnumKind:
		typeName = string(field.Enum().Name())
	default:
		typeName = field.Kind().String()
	}
	if field.IsList() {
		return "[]" + typeName
	}
	if field.IsMap() {
		return "map"
	}
	return typeName
}

func (b *CommandBuilder) addFlagWithPrefix(
	cmd *cobra.Command,
	standardMethodType pbreflection.StandardMethodType,
	fieldDescriptor protoreflect.FieldDescriptor,
	prefix string,
	depth int,
	methodName string,
) error {
	if depth > b.maxDepth {
		return nil
	}

	fieldBehavior, err := pbutil.GetFieldBehavior(fieldDescriptor)
	if err != nil {
		return fmt.Errorf("getting field behavior: %w", err)
	}

	var isRequired bool
	switch standardMethodType {
	case pbreflection.StandardMethodTypeCreate, pbreflection.StandardMethodTypeBatchCreate:
		if fieldBehavior.Identifier {
			return nil
		}
		isRequired = fieldBehavior.Required
	case pbreflection.StandardMethodTypeUpdate:
		if fieldBehavior.Immutable {
			return nil
		}
		isRequired = fieldBehavior.Identifier
	default:
		isRequired = fieldBehavior.Required
	}

	var defaultValue string
	if fieldDescriptor.Name() == "parent" && fieldDescriptor.Kind() == protoreflect.StringKind {
		var err error
		defaultValue, err = b.getParentDefault(fieldDescriptor)
		if err != nil {
			return fmt.Errorf("getting parent default for %q: %w", fieldDescriptor.Name(), err)
		}
	}
	if defaultValue != "" {
		isRequired = false
	}

	name := prefix + xstrings.ToKebabCase(string(fieldDescriptor.Name()))
	help := b.schema.GetComment(fieldDescriptor.FullName(), pbreflection.CommentStyleSingleLine)

	if isRequired {
		help = "(required) " + help
	}

	if fieldDescriptor.IsMap() {
		cmd.Flags().StringArray(name+"-key", nil, help+" (map keys)")
		cmd.Flags().StringArray(name+"-value", nil, help+" (map values)")
		if isRequired {
			cmd.MarkFlagRequired(name + "-key")
			cmd.MarkFlagRequired(name + "-value")
		}
		return nil
	}

	if fieldDescriptor.IsList() {
		cmd.Flags().StringArray(name, nil, help)
		if isRequired {
			cmd.MarkFlagRequired(name)
		}
		return nil
	}

	switch fieldDescriptor.Kind() {
	case protoreflect.MessageKind:
		switch fieldDescriptor.Message().FullName() {
		case timestampFullName:
			cmd.Flags().String(name, "", help+" (Format: RFC3339, e.g. 2006-01-02T15:04:05Z)")
			if isRequired {
				cmd.MarkFlagRequired(name)
			}
			return nil
		case decimalFullName:
			cmd.Flags().String(name, "", help+" (eg. 10.25)")
			if isRequired {
				cmd.MarkFlagRequired(name)
			}
			return nil
		case durationFullName:
			cmd.Flags().String(name, "", help+" (Format: Go duration, e.g. 1h30m)")
			if isRequired {
				cmd.MarkFlagRequired(name)
			}
			return nil
		case fieldMaskFullName:
			cmd.Flags().String(name, "", help+" (comma-separated paths)")
			if isRequired {
				cmd.MarkFlagRequired(name)
			}
			return nil

		default:
			cmd.Flags().Bool(name, false, help)
			if isRequired {
				cmd.MarkFlagRequired(name)
			}

			nestedFields := fieldDescriptor.Message().Fields()
			nestedPrefix := name + "."
			for i := 0; i < nestedFields.Len(); i++ {
				if err := b.addFlagWithPrefix(cmd, standardMethodType, nestedFields.Get(i), nestedPrefix, depth+1, methodName); err != nil {
					return err
				}
			}
		}

	case protoreflect.StringKind:
		cmd.Flags().String(name, defaultValue, help)
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		cmd.Flags().Int32(name, 0, help)
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		cmd.Flags().Int64(name, 0, help)
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		cmd.Flags().Uint32(name, 0, help)
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		cmd.Flags().Uint64(name, 0, help)
	case protoreflect.BoolKind:
		cmd.Flags().Bool(name, false, help)
	case protoreflect.FloatKind:
		cmd.Flags().Float32(name, 0, help)
	case protoreflect.DoubleKind:
		cmd.Flags().Float64(name, 0, help)
	case protoreflect.BytesKind:
		cmd.Flags().String(name, "", help)
	case protoreflect.EnumKind:
		enumHelp := b.schema.GetComment(fieldDescriptor.Enum().FullName(), pbreflection.CommentStyleSingleLine)
		if help != "" && enumHelp != "" {
			help = help + " (" + enumHelp + ")"
		} else if enumHelp != "" {
			help = enumHelp
		}
		cmd.Flags().String(name, "", help)
	}

	if isRequired {
		cmd.MarkFlagRequired(name)
	}
	return nil
}

func (b *CommandBuilder) invokeMethod(cmd *cobra.Command, method protoreflect.MethodDescriptor) error {
	request := dynamicpb.NewMessage(method.Input())
	if err := readJSONRequest(cmd, request); err != nil {
		return err
	}

	fields := method.Input().Fields()
	for i := 0; i < fields.Len(); i++ {
		if err := b.setFieldWithPrefix(request, fields.Get(i), cmd, "", 0); err != nil {
			return err
		}
	}

	if method.IsStreamingServer() || method.IsStreamingClient() {
		return b.invoker.InvokeStream(cmd.Context(), method, request, b.responseHandler)
	}

	response, err := b.invoker.Invoke(cmd.Context(), method, request)
	if err != nil {
		return err
	}
	return b.responseHandler(response)
}

func (b *CommandBuilder) setFieldWithPrefix(msg *dynamicpb.Message, field protoreflect.FieldDescriptor, cmd *cobra.Command, prefix string, depth int) error {
	if depth > b.maxDepth {
		return nil
	}
	name := prefix + xstrings.ToKebabCase(string(field.Name()))

	if field.IsMap() {
		return b.setMapField(msg, field, cmd, name)
	}

	if field.IsList() {
		return b.setListField(msg, field, cmd, name)
	}

	if field.Kind() == protoreflect.MessageKind {
		switch field.Message().FullName() {
		case timestampFullName:
			if !cmd.Flags().Changed(name) {
				return nil
			}
			str, err := cmd.Flags().GetString(name)
			if err != nil {
				return err
			}
			t, err := time.Parse(time.RFC3339, str)
			if err != nil {
				return fmt.Errorf("parsing %s as timestamp: %w", name, err)
			}
			ts := timestamppb.New(t)
			nested := msg.Mutable(field).Message()
			nested.Set(nested.Descriptor().Fields().ByName("seconds"), protoreflect.ValueOfInt64(ts.Seconds))
			nested.Set(nested.Descriptor().Fields().ByName("nanos"), protoreflect.ValueOfInt32(ts.Nanos))
			return nil

		case decimalFullName:
			if !cmd.Flags().Changed(name) {
				return nil
			}
			str, err := cmd.Flags().GetString(name)
			if err != nil {
				return err
			}
			dec := decimal.Decimal{
				Value: str,
			}
			nested := msg.Mutable(field).Message()
			nested.Set(nested.Descriptor().Fields().ByName("value"), protoreflect.ValueOfString(dec.Value))
			return nil

		case durationFullName:
			if !cmd.Flags().Changed(name) {
				return nil
			}
			str, err := cmd.Flags().GetString(name)
			if err != nil {
				return err
			}
			d, err := time.ParseDuration(str)
			if err != nil {
				return fmt.Errorf("parsing %s as duration: %w", name, err)
			}
			dur := durationpb.New(d)
			nested := msg.Mutable(field).Message()
			nested.Set(nested.Descriptor().Fields().ByName("seconds"), protoreflect.ValueOfInt64(dur.Seconds))
			nested.Set(nested.Descriptor().Fields().ByName("nanos"), protoreflect.ValueOfInt32(dur.Nanos))
			return nil

		case fieldMaskFullName:
			if !cmd.Flags().Changed(name) {
				return nil
			}
			str, err := cmd.Flags().GetString(name)
			if err != nil {
				return err
			}
			var paths []string
			if str != "" {
				paths = strings.Split(str, ",")
			}
			fm := &fieldmaskpb.FieldMask{Paths: paths}
			fm.Normalize()
			nested := msg.Mutable(field).Message()
			pathsList := nested.Mutable(nested.Descriptor().Fields().ByName("paths")).List()
			for _, p := range fm.Paths {
				pathsList.Append(protoreflect.ValueOfString(strings.TrimSpace(p)))
			}
			return nil

		default:
			explicitlySet, _ := cmd.Flags().GetBool(name)
			hasNestedChanges := b.anyNestedFlagChanged(cmd, field, name+".", depth)

			if !explicitlySet && !hasNestedChanges {
				return nil
			}

			nestedMsg := msg.Mutable(field).Message()
			nestedFields := field.Message().Fields()
			for i := 0; i < nestedFields.Len(); i++ {
				if err := b.setFieldWithPrefix(nestedMsg.(*dynamicpb.Message), nestedFields.Get(i), cmd, name+".", depth+1); err != nil {
					return err
				}
			}
			return nil
		}
	}

	if !cmd.Flags().Changed(name) {
		// A flag's default fills only what the JSON request left unset.
		if field.Kind() == protoreflect.StringKind && !msg.Has(field) {
			if v, _ := cmd.Flags().GetString(name); v != "" {
				msg.Set(field, protoreflect.ValueOfString(v))
			}
		}
		return nil
	}

	val, err := b.getScalarValueByName(field, cmd, name)
	if err != nil {
		return err
	}
	if val.IsValid() {
		msg.Set(field, val)
	}
	return nil
}

func (b *CommandBuilder) anyNestedFlagChanged(cmd *cobra.Command, field protoreflect.FieldDescriptor, prefix string, depth int) bool {
	if depth > b.maxDepth {
		return false
	}
	if field.Kind() != protoreflect.MessageKind {
		return cmd.Flags().Changed(prefix[:len(prefix)-1])
	}
	nestedFields := field.Message().Fields()
	for i := 0; i < nestedFields.Len(); i++ {
		f := nestedFields.Get(i)
		name := prefix + xstrings.ToKebabCase(string(f.Name()))
		if f.IsMap() {
			if cmd.Flags().Changed(name+"-key") || cmd.Flags().Changed(name+"-value") {
				return true
			}
		} else if f.Kind() == protoreflect.MessageKind && !f.IsList() {
			if b.anyNestedFlagChanged(cmd, f, name+".", depth+1) {
				return true
			}
		} else if cmd.Flags().Changed(name) {
			return true
		}
	}
	return false
}

func (b *CommandBuilder) setListField(msg *dynamicpb.Message, field protoreflect.FieldDescriptor, cmd *cobra.Command, name string) error {
	vals, err := cmd.Flags().GetStringArray(name)
	if err != nil {
		return err
	}

	list := msg.Mutable(field).List()
	for _, v := range vals {
		if field.Kind() == protoreflect.MessageKind {
			nested := dynamicpb.NewMessage(field.Message())
			if err := pbutil.JSONUnmarshal([]byte(v), nested); err != nil {
				return fmt.Errorf("parsing %s: %w", name, err)
			}
			list.Append(protoreflect.ValueOfMessage(nested))
		} else {
			elem, err := parseScalar(field, v)
			if err != nil {
				return err
			}
			list.Append(elem)
		}
	}
	return nil
}

func (b *CommandBuilder) setMapField(msg *dynamicpb.Message, field protoreflect.FieldDescriptor, cmd *cobra.Command, name string) error {
	keys, err := cmd.Flags().GetStringArray(name + "-key")
	if err != nil {
		return err
	}
	values, err := cmd.Flags().GetStringArray(name + "-value")
	if err != nil {
		return err
	}
	if len(keys) != len(values) {
		return fmt.Errorf("%s: number of keys (%d) must match number of values (%d)", name, len(keys), len(values))
	}
	if len(keys) == 0 {
		return nil
	}

	mapField := msg.Mutable(field).Map()
	keyDescriptor := field.MapKey()
	valueDescriptor := field.MapValue()

	for i := range keys {
		k, err := parseScalar(keyDescriptor, keys[i])
		if err != nil {
			return fmt.Errorf("parsing map key %q: %w", keys[i], err)
		}
		v, err := parseScalar(valueDescriptor, values[i])
		if err != nil {
			return fmt.Errorf("parsing map value %q: %w", values[i], err)
		}
		mapField.Set(k.MapKey(), v)
	}
	return nil
}

func (b *CommandBuilder) getScalarValueByName(field protoreflect.FieldDescriptor, cmd *cobra.Command, name string) (protoreflect.Value, error) {
	flags := cmd.Flags()

	switch field.Kind() {
	case protoreflect.StringKind:
		v, err := flags.GetString(name)
		return protoreflect.ValueOfString(v), err

	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		v, err := flags.GetInt32(name)
		return protoreflect.ValueOfInt32(v), err

	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		v, err := flags.GetInt64(name)
		return protoreflect.ValueOfInt64(v), err

	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		v, err := flags.GetUint32(name)
		return protoreflect.ValueOfUint32(v), err

	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		v, err := flags.GetUint64(name)
		return protoreflect.ValueOfUint64(v), err

	case protoreflect.BoolKind:
		v, err := flags.GetBool(name)
		return protoreflect.ValueOfBool(v), err

	case protoreflect.FloatKind:
		v, err := flags.GetFloat32(name)
		return protoreflect.ValueOfFloat32(v), err

	case protoreflect.DoubleKind:
		v, err := flags.GetFloat64(name)
		return protoreflect.ValueOfFloat64(v), err

	case protoreflect.BytesKind:
		v, err := flags.GetString(name)
		return protoreflect.ValueOfBytes([]byte(v)), err

	case protoreflect.EnumKind:
		v, err := flags.GetString(name)
		if err != nil {
			return protoreflect.Value{}, err
		}
		enumVal := field.Enum().Values().ByName(protoreflect.Name(v))
		if enumVal == nil {
			return protoreflect.Value{}, fmt.Errorf("unknown enum value: %s", v)
		}
		return protoreflect.ValueOfEnum(enumVal.Number()), nil
	}

	return protoreflect.Value{}, nil
}

func parseScalar(field protoreflect.FieldDescriptor, s string) (protoreflect.Value, error) {
	switch field.Kind() {
	case protoreflect.StringKind:
		return protoreflect.ValueOfString(s), nil
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		var v int32
		_, err := fmt.Sscanf(s, "%d", &v)
		return protoreflect.ValueOfInt32(v), err
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		var v int64
		_, err := fmt.Sscanf(s, "%d", &v)
		return protoreflect.ValueOfInt64(v), err
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		var v uint32
		_, err := fmt.Sscanf(s, "%d", &v)
		return protoreflect.ValueOfUint32(v), err
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		var v uint64
		_, err := fmt.Sscanf(s, "%d", &v)
		return protoreflect.ValueOfUint64(v), err
	case protoreflect.BoolKind:
		return protoreflect.ValueOfBool(s == "true"), nil
	case protoreflect.FloatKind:
		var v float32
		_, err := fmt.Sscanf(s, "%f", &v)
		return protoreflect.ValueOfFloat32(v), err
	case protoreflect.DoubleKind:
		var v float64
		_, err := fmt.Sscanf(s, "%f", &v)
		return protoreflect.ValueOfFloat64(v), err
	default:
		return protoreflect.Value{}, fmt.Errorf("unsupported list element type: %v", field.Kind())
	}
}

// parentPatternsOf returns the parent name pattern of each of the resource's
// patterns, i.e. each pattern with the resource's own trailing segments
// removed. Non-singleton patterns end in "collection/{id}" (two segments);
// singleton patterns end in a literal segment (one segment).
func parentPatternsOf(resourceDescriptor *annotations.ResourceDescriptor) []string {
	seen := map[string]bool{}
	var parents []string
	for _, pattern := range resourceDescriptor.GetPattern() {
		segments := strings.Split(pattern, "/")
		strip := 2
		if !strings.HasSuffix(segments[len(segments)-1], "}") {
			strip = 1
		}
		if len(segments) <= strip {
			continue
		}
		parent := strings.Join(segments[:len(segments)-strip], "/")
		if seen[parent] {
			continue
		}
		seen[parent] = true
		parents = append(parents, parent)
	}
	return parents
}

// wildcardFormats returns the deduplicated wildcard form of each pattern,
// with every variable segment replaced by '-'.
func wildcardFormats(patterns []string) []string {
	seen := map[string]bool{}
	var formats []string
	for _, pattern := range patterns {
		format := patternSegmentRegexp.ReplaceAllString(pattern, "-")
		if seen[format] {
			continue
		}
		seen[format] = true
		formats = append(formats, format)
	}
	return formats
}

// getParentDefault resolves a wildcard default for a parent flag. The parent
// field may reference the parent resource directly (type) or reference the
// child resource (child_type), in which case parent patterns are derived from
// the child's patterns. A default is only returned when it is unambiguous,
// i.e. a single wildcard format exists across all patterns; otherwise the
// flag keeps no default and the accepted formats are documented in its help
// text (via the pbreflection comment augmentation).
func (b *CommandBuilder) getParentDefault(fieldDescriptor protoreflect.FieldDescriptor) (string, error) {
	resourceReference, err := pbutil.GetExtension[*annotations.ResourceReference](fieldDescriptor.Options(), annotations.E_ResourceReference)
	if err != nil {
		if errors.Is(err, pbutil.ErrExtensionNotFound) {
			return "", nil
		}
		return "", fmt.Errorf("getting resource reference: %w", err)
	}

	var parentPatterns []string
	switch {
	case resourceReference.GetType() != "":
		resourceDescriptor, err := b.schema.GetResourceDescriptor(resourceReference.GetType())
		if err != nil {
			return "", err
		}
		parentPatterns = resourceDescriptor.GetPattern()
	case resourceReference.GetChildType() != "":
		resourceDescriptor, err := b.schema.GetResourceDescriptor(resourceReference.GetChildType())
		if err != nil {
			return "", err
		}
		parentPatterns = parentPatternsOf(resourceDescriptor)
	default:
		return "", nil
	}

	formats := wildcardFormats(parentPatterns)
	if len(formats) != 1 {
		return "", nil
	}
	return formats[0], nil
}
