"""Check native control routines and state layouts in two Apple Silicon releases."""
from collections import Counter, defaultdict
import hashlib
import json
import mmap
from pathlib import Path
import re
import struct
import subprocess
import sys

suite = sys.argv[1]
if suite not in ("plan", "sf1"):
    raise ValueError("expected plan or sf1")
before, after, out, callees = map(Path, sys.argv[2:])
patterns = {'plan': {'memory_table_scan': 'MemTable.*4scan(?:28_.*)?17h',
          'projection_pushdown': 'ProjectionPushdown.*8optimize17h',
          'planning_driver': 'planning_attribution.*9plan_once28_.*17h',
          'native_parse_entry': 'SessionState16sql_to_statement17h',
          'native_parse_statement': 'DFParser15parse_statement17h',
          'native_parse_statements': 'DFParser16parse_statements17h',
          'native_table_references': 'SessionState24resolve_table_references17h',
          'native_statement_lowering': 'SqlToRel.*17statement_to_plan17h',
          'native_physical_entry': 'DataFrame20create_physical_plan28_.*17h',
          'native_physical_planner': 'DefaultPhysicalPlanner.*20create_physical_plan28_.*17h',
          'native_initial_physical_planner': 'DefaultPhysicalPlanner19create_initial_plan28_.*17h',
          'native_physical_expression': 'SessionState20create_physical_expr17h',
          'physical_expression_lowering': 'datafusion_physical_expr7planner20create_physical_expr17h',
          'hash_join_constructor': 'hash_join4exec12HashJoinExec7try_new17h',
          'join_optimizer': 'JoinSelection.*8optimize17h',
          'datasource_plan_constructor': 'DataSourceExec3new17h',
          'plan_properties_constructor': 'PlanProperties3new17h',
          'native_projection_constructor': 'ProjectionExec7try_new17h',
          'hash_join_marker': '\\.\\.HashJoinExec.*\\$GT\\$7execute17h',
          'projection_marker': '\\.\\.projection\\.\\.ProjectionExec.*\\$GT\\$7execute17h',
          'source_marker': 'DataSourceExec.*\\$GT\\$7execute17h'},
 'sf1': {'native_query_builder': 'execution17create_query_plan(?:28_.*)?17h',
         'timed_query_driver': 'execution13measure_query(?:28_.*)?17h',
         'stream_drain_driver': 'execution15drain_execution(?:28_.*)?17h',
         'native_sql_parse': 'SessionState16sql_to_statement17h',
         'native_sql_lowering': 'SqlToRel.*17statement_to_plan17h',
         'native_physical_plan': 'DataFrame20create_physical_plan28_.*17h',
         'projection': 'ProjectionExec.*7execute17h',
         'projection_stream': 'ProjectionStream.*9poll_next17h',
         'projector': 'Projector.*13project_batch17h',
         'case': 'CaseExpr.*8evaluate17h',
         'cast_expression': '\\.\\.CastExpr.*8evaluate17h',
         'concat': 'ConcatFunc.*16invoke_with_args17h',
         'scalar_expression': 'ScalarFunctionExpr.*8evaluate17h',
         'remainder': 'BinaryExpr.*8evaluate17h',
         'arrow_cast': 'arrow_cast4cast4cast17h',
         'arrow_cast_dispatch': 'arrow_cast4cast17cast_with_options17h',
         'arrow_view_timestamp': 'arrow_cast4cast6string22cast_view_to_timestamp17h',
         'arrow_timestamp_fields': 'arrow_cast5parse18string_to_datetime17h',
         'delta_scan': 'DeltaScanExec.*7execute17h',
         'parquet_stream': 'ParquetRecordBatchStream.*9poll_next17h',
         'substr': 'SubstrFunc.*16invoke_with_args17h',
         'date_parser': 'arrow_cast5parse12parse_date3217h',
         'to_char': 'ToCharFunc.*16invoke_with_args17h',
         'to_char_array': 'to_char13to_char_array17h',
         'column': '\\.\\.column\\.\\.Column.*\\$GT\\$8evaluate17h'}}[suite]

def call(*args):
    return subprocess.check_output(['xcrun', *args], text=True, timeout=40)

class Image:
    def __init__(self, path):
        self.path = path
        self.code = set()
        self.by_address = defaultdict(set)
        for line in call('llvm-nm', '--defined-only', '--format=posix', path).splitlines():
            cols = line.split()
            if len(cols) < 4 or not re.fullmatch(r'[\da-f]+', cols[2]):
                continue
            name, kind, address, _ = cols[:4]
            self.by_address[int(address, 16)].add(name)
            if kind in {'T', 't'}:
                self.code.add(name)
        self.stubs = {}
        for line in call('llvm-objdump', '--macho', '--indirect-symbols', path).splitlines():
            if line.startswith('Indirect symbols for') and '(__TEXT,__stubs)' not in line:
                break
            if match := re.fullmatch(r'(0x[\da-f]+)\s+\d+\s+(\S+)', line):
                self.stubs[int(match[1], 16)] = match[2]
        with path.open('rb') as stream:
            self.binary = mmap.mmap(stream.fileno(), 0, access=mmap.ACCESS_READ)
        assert struct.unpack_from('<I', self.binary)[0] == 0xfeedfacf
        position = 32
        self.segments = []
        self.cstrings = None
        self.text_constants = None
        self.data_constants = None
        for _ in range(struct.unpack_from('<I', self.binary, 16)[0]):
            command, command_size = struct.unpack_from('<II', self.binary, position)
            if command == 0x19:
                vm, _, offset, size = struct.unpack_from('<QQQQ', self.binary, position + 24)
                self.segments.append((vm, offset, size))
                nsections = struct.unpack_from('<I', self.binary, position + 64)[0]
                for number in range(nsections):
                    section = position + 72 + number * 80
                    section_name = self.binary[section:section + 16].rstrip(b'\0')
                    if section_name == b'__const' and self.binary[section+16:section+32].rstrip(b'\0') == b'__TEXT':
                        self.text_constants = struct.unpack_from('<QQI', self.binary, section + 32)
                    if section_name == b'__const' and self.binary[section+16:section+32].rstrip(b'\0') == b'__DATA_CONST':
                        self.data_constants = struct.unpack_from('<QQI', self.binary, section + 32)
                    if section_name == b'__cstring':
                        self.cstrings = struct.unpack_from('<QQI', self.binary, section + 32)
            position += command_size
        self.rebases = {int(match[1], 16) for line in call('llvm-objdump', '--macho', '--rebase', path).splitlines()
                        if (match := re.search(r' (0x[\da-fA-F]+) +pointer$', line))}
        self.binds = {}
        for line in call('llvm-objdump', '--macho', '--indirect-symbols', path).splitlines():
            if match := re.fullmatch(r'(0x[\da-f]+)\s+\d+\s+(\S+)', line):
                self.binds[int(match[1], 16)] = match[2]

    def bytes_at(self, address, size):
        for vm, offset, length in self.segments:
            if vm <= address and address + size <= vm + length:
                start = offset + address - vm
                return self.binary[start:start + size]
        return None

    def data_const_contains(self, address, size):
        vm, length, _ = self.data_constants
        return vm <= address and address + size <= vm + length

    def constants_at(self, address):
        vm, size, offset = self.text_constants
        if vm <= address and address + 4096 <= vm + size:
            start = offset + address - vm
            return self.binary[start:start + 4096]
        return None

    def cstring_at(self, address):
        if self.cstrings is not None:
            vm, size, offset = self.cstrings
            if vm <= address < vm + size:
                start = offset + address - vm
                end = self.binary.find(b'\0', start, offset + size)
                if end > start:
                    return self.binary[start:end]
        return None

def instructions(path, name):
    value = call('llvm-objdump', '--no-show-raw-insn', '--symbolize-operands', f'--disassemble-symbols={name}', path)
    result = [re.sub(r'\s+', ' ', match[1].partition(' ;')[0]).strip()
              for line in value.splitlines() if (match := re.match(r'^\s*[\da-f]+:\s+(.+)$', line))]
    assert result, name
    return result

def digest(lines):
    return hashlib.sha256('\n'.join(lines).encode()).hexdigest()

pattern = re.compile(r'^__ZN')
images = [Image(path) for path in (before, after)]


def strip_hash(name):
    return re.sub(r'17h[\da-f]{16}E$', '', name)


stem_counts = [Counter(strip_hash(name) for name in im.code) for im in images]


shared_code = images[0].code & images[1].code
unshared_counts = [Counter(strip_hash(name) for name in im.code - shared_code) for im in images]


def named_matches(names):
    shared = names[0] & names[1]
    if shared:
        return shared
    stems = [{strip_hash(n) for n in side if n in im.code} for side, im in zip(names, images)]
    identities = {stem for stem in stems[0] & stems[1] if all(c[stem] == 1 for c in stem_counts)}
    unmatched = [{strip_hash(n) for n in side & (im.code - shared_code)} for side, im in zip(names, images)]
    return identities | {stem for stem in unmatched[0] & unmatched[1]
                         if all(c[stem] == 1 for c in unshared_counts)}


def comparable_symbols(selector):
    names = [{name for name in im.code if pattern.search(name) and re.search(selector, name)} for im in images]
    shared = names[0] & names[1]
    yield from ((name, name) for name in sorted(shared))
    stems = [defaultdict(list), defaultdict(list)]
    for entries, unpaired in zip(stems, names):
        for name in sorted(unpaired - shared):
            entries[strip_hash(name)].append(name)
    for stem in sorted(stems[0].keys() | stems[1].keys()):
        a, b = stems[0][stem], stems[1][stem]
        if len(a) == len(b) == 1:
            yield a[0], b[0]
        else:
            yield from ((name, None) for name in a)
            yield from ((None, name) for name in b)


def named_or_readonly_destinations(addresses):
    names = [im.by_address.get(addr, set()) for im, addr in zip(images, addresses)]
    shared = named_matches(names)
    if shared:
        return f'symbol({sorted(shared)[0]})'
    values = [im.cstring_at(addr) for im, addr in zip(images, addresses)]
    if values[0] is not None and values[0] == values[1]:
        return f'cstring({hashlib.sha256(values[0]).hexdigest()})'
    values = [im.constants_at(addr) for im, addr in zip(images, addresses)]
    if values[0] is not None and values[0] == values[1]:
        return f'readonly({hashlib.sha256(values[0]).hexdigest()})'
    return None


def same_rebased_data(addresses, minimum, *, nested=False):
    if any(addr % 8 or not im.data_const_contains(addr, minimum) for im, addr in zip(images, addresses)):
        return None
    values = []
    for offset in range(0, minimum if nested else 512, 8):
        positions = [address + offset for address in addresses]
        if any(not im.data_const_contains(pos, 8) for im, pos in zip(images, positions)):
            break
        rebased = [pos in im.rebases for im, pos in zip(images, positions)]
        contents = [im.bytes_at(pos, 8) for im, pos in zip(images, positions)]
        if all(rebased):
            targets = [int.from_bytes(raw, 'little') for raw in contents]
            dest = named_or_readonly_destinations(targets)
            if dest is None and not nested and offset >= 24:
                # A Rust trait vtable can point to a supertrait vtable.
                if supertrait := same_rebased_data(targets, 32, nested=True):
                    dest = f'supertrait({supertrait[0]},{supertrait[1]})'
            if dest is None:
                break
            values.append(dest)
        elif any(rebased) or contents[0] != contents[1]:
            break
        else:
            values.append(contents[0].hex())
    checked = len(values) * 8
    if checked < minimum or not any(pos in images[0].rebases for pos in range(addresses[0], addresses[0]+checked, 8)):
        return None
    return checked, hashlib.sha256('\n'.join(values).encode()).hexdigest()


def readonly_inside_named_symbol(lines, pages, offsets):
    anchors = [re.search(r" <([^<>+]+)(?:\+(0x[\da-f]+))?>$", text) for text in lines]
    if not all(anchors) or anchors[0][1] != anchors[1][1]:
        return None
    name = anchors[0][1]
    displacements = [int(anchor[2], 16) if anchor[2] else 0 for anchor in anchors]
    relatives = [distance + int(offset[2], 0) for distance, offset in zip(displacements, offsets)]
    if relatives[0] != relatives[1]:
        return None
    sites = [int(page[2], 16) for page in pages]
    if not all(name in im.by_address.get(site - distance, ())
               for im, site, distance in zip(images, sites, displacements)):
        return None
    targets = [site + int(offset[2], 0) for site, offset in zip(sites, offsets)]
    width = 4096
    data = [im.bytes_at(address, width) for im, address in zip(images, targets)]
    if data[0] is None or data[0] != data[1]:
        return None
    return f"{name}+{relatives[0]:#x},{width},{hashlib.sha256(data[0]).hexdigest()}"


def normalize(a, b):
    a, b = list(a), list(b)
    normalized = Counter()
    if len(a) != len(b):
        return a, b, normalized
    for index, (left, right) in enumerate(zip(a, b)):
        branches = [re.fullmatch(r'(b(?:l)?) <([^<>+]+)>', inst) for inst in (left,right)]
        if all(branches) and branches[0][1] == branches[1][1] and left != right:
            targets = named_matches([{m[2]} for m in branches])
            if targets:
                a[index] = b[index] = branches[0][1] + ' <' + sorted(targets)[0] + '>'
                normalized['unique_callee_stems'] += 1
                continue
        pieces = [re.fullmatch(r'(b(?:l)?) <dyld_stub_binder\+(0x[\da-f]+)>', text) for text in (left, right)]
        if all(pieces) and pieces[0][1] == pieces[1][1]:
            targets = [im.stubs.get(int(m[2], 16)) for im, m in zip(images, pieces)]
            if targets[0] is not None and targets[0] == targets[1]:
                a[index] = b[index] = f'{pieces[0][1]} imported({targets[0]})'
                normalized['import_stubs'] += 1
                continue
        pages = [re.fullmatch(r'adrp (x\d+), (0x[\da-f]+)(?: .*)?', text) for text in (left, right)]
        if not all(pages) or pages[0][1] != pages[1][1] or index + 1 == len(a):
            continue
        register = pages[0][1]
        next_pair = (a[index + 1], b[index + 1])
        offsets = [re.fullmatch(rf'add (x\d+), {register}, #(0x[\da-f]+|\d+)', text) for text in next_pair]
        matched = None
        if all(offsets) and offsets[0][1] == offsets[1][1]:
            dest = [int(page[2], 16) + int(offset[2], 0) for page, offset in zip(pages, offsets)]
            names = [im.by_address.get(addr, set()) for im, addr in zip(images, dest)]
            shared = named_matches(names)
            strings = [im.cstring_at(addr) for im, addr in zip(images, dest)]
            constants = [im.constants_at(addr) for im, addr in zip(images, dest)]
            if shared:
                target = sorted(shared)[0]
                matched = f'add {offsets[0][1]}, {register}, symbol({target})'
                normalized['symbol_page_destinations'] += 1
            elif strings[0] is not None and strings[0] == strings[1]:
                matched = f'add {offsets[0][1]}, {register}, cstring({hashlib.sha256(strings[0]).hexdigest()})'
                normalized['equal_cstring_destinations'] += 1
            elif constants[0] is not None and constants[0] == constants[1]:
                matched = f'add {offsets[0][1]}, {register}, constants({hashlib.sha256(constants[0]).hexdigest()})'
                normalized['equal_readonly_constant_windows'] += 1
            elif record := readonly_inside_named_symbol((left, right), pages, offsets):
                matched = f'add {offsets[0][1]}, {register}, linked_readonly({record})'
                normalized['matched_readonly_symbol_offsets'] += 1
            else:
                # Panic paths take a 24-byte Rust Location. Other relocated
                # records must match in at least 64 bytes, including rebases.
                following = (a[index+2], b[index+2]) if index+2 < len(a) else ('', '')
                minimum = 24 if following[0] == following[1] and following[0].startswith('bl <') and 'panic' in following[0] else 64
                if data := same_rebased_data(dest, minimum):
                    matched = f'add {offsets[0][1]}, {register}, relocated_record({data[0]},{data[1]})'
                    normalized[f'equal_rebased_data_bytes_{data[0]}'] += 1
        else:
            loads = [re.fullmatch(rf'ldr ([qxdwshb]\d+), \[{register}(?:, #(0x[\da-f]+|\d+))?\]', text) for text in next_pair]
            if all(loads) and loads[0][1] == loads[1][1]:
                sizes = {'q': 16, 'x': 8, 'd': 8, 'w': 4, 's': 4, 'h': 2, 'b': 1}
                width = sizes[loads[0][1][0]]
                dest = [int(page[2], 16) + (int(load[2], 0) if load[2] else 0) for page, load in zip(pages, loads)]
                vals = [im.bytes_at(addr, width) for im, addr in zip(images, dest)]
                if vals[0] is not None and vals[0] == vals[1]:
                    matched = f'ldr {loads[0][1]}, {register}, equal_bytes({vals[0].hex()})'
                    normalized['equal_loaded_bytes'] += 1
        if matched is not None:
            a[index] = b[index] = f'adrp {register}, linked_page'
            a[index + 1] = b[index + 1] = matched
    return a, b, normalized


reports = {}
for label, selector in patterns.items():
    compared = []
    for left, right in comparable_symbols(selector):
        if not left or not right:
            compared.append({'staging_symbol': left, 'candidate_symbol': right, 'status': 'unmatched_symbol'})
            continue
        raw_a, raw_b = instructions(before, left), instructions(after, right)
        a, b, replaced = normalize(raw_a, raw_b)
        pairs = [(x, y) for x, y in zip(a, b) if x != y]
        compared.append({'staging_symbol': left, 'candidate_symbol': right,
                         'instructions': [len(a), len(b)],
                         'normalized_sha256': [digest(a), digest(b)],
                         'entry_stack': [[i for i in codes[:18] if re.search(r'\bsp\b', i)] for codes in (a, b)],
                         'normalizations': dict(replaced),
                         'normalized_match': a == b,
                         'unresolved_operands': len(pairs) if len(a) == len(b) else None,
                         'operand_classes': dict(Counter(x.split()[0] + '/' + y.split()[0] for x,y in pairs)),
                         'operand_examples': pairs[:12] if len(a) == len(b) else [],
                         'status': 'compared'})
    reports[label] = compared
output = {'routines': reports,
          'method': 'Apple LLVM Mach-O arm64 disassembly removes instruction addresses and symbolizes calls and local branches. Normalize calls to the same Mach-O stub target. Normalize adjacent page/offset pairs only when the linked symbol, full C string, 4096 destination bytes in __TEXT,__const, or exact loaded bytes match. Resolve loader-declared rebases when comparing data-constant records, including their pointees, nested supertrait vtables and unchanged scalar fields. Retain all other operands, including stack and field offsets and unresolved linked page destinations.'}
state_methods = {'plan': {'HashJoinExec': ('hash_join_marker', 168),
          'ProjectionExec': ('projection_marker', 168),
          'DataSourceExec': ('source_marker', 168)},
 'sf1': {'ProjectionExec': ('projection', 168),
         'ProjectionStream': ('projection_stream', 24),
         'DeltaScanExec': ('delta_scan', 168),
         'CaseExpr': ('case', 112),
         'CastExpr': ('cast_expression', 112),
         'Column': ('column', 112),
         'ScalarFunctionExpr': ('scalar_expression', 112),
         'BinaryExpr': ('remainder', 112)}}[suite]

def find_vtable(image, name, method_offset):
    symbols = {address for address, labels in image.by_address.items() if name in labels}
    found = []
    for address in sorted(image.rebases):
        start = address - method_offset
        if start % 8 or not image.data_const_contains(start, method_offset + 8):
            continue
        if int.from_bytes(image.bytes_at(address, 8), 'little') not in symbols:
            continue
        drop, size, alignment = struct.unpack('<QQQ', image.bytes_at(start, 24))
        if not (0 < size <= 2048 and alignment in (1, 2, 4, 8, 16) and size % alignment == 0):
            continue
        if drop != 0 and start not in image.rebases:
            continue
        found.append((start, size, alignment))
    return found


state = {}
for label, (selected_method, offset) in state_methods.items():
    candidates = [r for r in reports[selected_method] if r.get('status') == 'compared']
    if len(candidates) != 1:
        state[label] = dict(matches=False, reason="method identity is missing or ambiguous", count=len(candidates))
        continue
    row, = candidates
    matches = [find_vtable(image, row[role + '_symbol'], offset)
               for image, role in zip(images, ('staging', 'candidate'))]
    old, new = matches
    unmatched = list(new)
    checked = []
    for a in old:
        for index, b in enumerate(unmatched):
            if a[1:] == b[1:] and (entry := same_rebased_data((a[0], b[0]), offset + 8)):
                checked.append(entry)
                unmatched.pop(index)
                break
    state[label] = {
        'method': selected_method,
        'method_offset': offset,
        'size_and_alignment': [sorted({r[1:] for r in side}) for side in matches],
        'candidate_vtable_counts': [len(side) for side in matches],
        'matching_rebased_records': checked,
        'matches': bool(checked) and len(checked) == len(old) == len(new),
    }
output['vtable_state_layouts'] = state
output['method'] += ' Readonly address operands can also match at the same offset inside a linked symbol when its verified destination bytes match. Resolve each selected vtable method slot to its linked symbol and read the size and alignment from its header.'
output['method'] += ' A direct branch target or rebased function pointer can also match by its fully qualified Rust name with the compiler hash removed when that name identifies one code symbol in each executable or one remaining pair after identical symbols have been matched. Ambiguous, renamed or unmatched targets keep their operands.'
out.write_text(json.dumps(output, indent=2) + '\n')

import functools
@functools.lru_cache(maxsize=2048)
def routine(role, name):
    return instructions((before,after)[role],name)

def describe(left,right,level):
    a,b,stats=normalize(routine(0,left),routine(1,right))
    bad, children = Counter(), set()
    for x,y in zip(a,b):
        if x==y:
            continue
        bad[x.partition(' ')[0]+'/'+y.partition(' ')[0]]+=1
        bs=[re.fullmatch(r'(?:bl|b) <([^<>+]+)>',z) for z in (x,y)]
        if all(bs):
            l,r=bs[0][1],bs[1][1]
            if l in images[0].code and r in images[1].code and strip_hash(l)==strip_hash(r):
                children.add((l,r))
    return dict(staging_symbol=left,candidate_symbol=right,depth=level,
            instructions=[len(a),len(b)], normalized_sha256=[digest(a),digest(b)],
            normalized_match=(a==b), operand_classes=dict(bad),
            entry_stack=[[x for x in v[:18] if re.search(r'\bsp\b', x)] for v in (a,b)],
            normalizations=dict(stats)), children

selected={
    'plan':['native_statement_lowering','native_physical_entry','planning_driver'],
    'sf1':['native_sql_lowering','native_physical_plan','native_query_builder','timed_query_driver']
}[suite]
original=output
by_pair={}
sources={}
for label in selected:
    for obj in original['routines'][label]:
        if obj.get('status')=='compared':
            pair=obj['staging_symbol'],obj['candidate_symbol']
            sources[pair]=set([label])
pending=list(sources)
for level in range(3):
    nxt=set()
    for pair in sorted(pending):
        if pair in by_pair:continue
        record,children=describe(*pair,level)
        by_pair[pair]=record
        for child in children:
            sources.setdefault(child,set()).update(sources[pair])
            if child not in by_pair:nxt.add(child)
    print('Depth',level,'paired bodies',len(by_pair),flush=True)
    pending=nxt
    if not pending:break
for pair,row in by_pair.items():
    row['parents']=sorted(sources[pair])
callees.write_text(json.dumps(dict(suite=suite,routines=list(by_pair.values())),indent=2)+'\n')
