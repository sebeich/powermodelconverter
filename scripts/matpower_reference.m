% Solve a MATPOWER case natively and print its operating point as JSON.
%
% Usage:  octave-cli scripts/matpower_reference.m <case.m>
%
% This is the source-side oracle for MATPOWER routes. pmc reads and writes the
% .m format through `matpowercaseframes`, which parses but does not solve; the
% reference operating point therefore has to come from MATPOWER itself, run here
% on Octave, exactly as PowerModels.jl and PMD.jl are run for their formats.
%
% Emits one JSON object on the last stdout line:
%   {"case": ..., "success": 0|1, "baseMVA": ..., "slack_p_mw": ..., "slack_q_mvar": ...,
%    "bus": [{"bus_i":..,"vm_pu":..,"va_deg":..}, ...]}

1;  % marks this file as a script, so the helper functions below are allowed

function s = ifelse_str(condition, when_true, when_false)
  if condition
    s = when_true;
  else
    s = when_false;
  end
end

function s = join_num(values, fmt)
  values = values(:)';
  if isempty(values)
    s = '';
  else
    s = strjoin(arrayfun(@(x) sprintf(fmt, x), values, 'UniformOutput', false), ',');
  end
end

args = argv();
if numel(args) < 1
  error('usage: matpower_reference.m <case.m>');
end
casefile = args{1};

addpath(genpath(getenv('MATPOWER_HOME')));

[pathstr, name, ~] = fileparts(casefile);
addpath(pathstr);

mpopt = mpoption('verbose', 0, 'out.all', 0);
mpc = loadcase(name);
r = runpf(mpc, mpopt);

% Generation at the reference buses. Deliberately NOT net of co-located load:
% pandapower reports the external grid's supply, and a load at the same bus is a
% separate element, so netting here would compare two different quantities. In
% pglib_opf_case5_pjm the reference bus also carries a 400 MW load, which is
% exactly the discrepancy this avoids.
ref = find(r.bus(:, 2) == 3);
slack_p = 0; slack_q = 0;
for k = 1:numel(ref)
  b = r.bus(ref(k), 1);
  gi = find(r.gen(:, 1) == b & r.gen(:, 8) > 0);
  slack_p = slack_p + sum(r.gen(gi, 2));
  slack_q = slack_q + sum(r.gen(gi, 3));
end

parts = {};
for i = 1:rows(r.bus)
  parts{end+1} = sprintf('{"bus_i":%d,"vm_pu":%.12g,"va_deg":%.12g}', ...
                         r.bus(i, 1), r.bus(i, 8), r.bus(i, 9));
end

% Branch-flow and Y-bus checks: branch flows (power into the branch at each end; columns PF, QF,
% PT, QT) and the bus admittance matrix MATPOWER solves with (makeYbus on the
% internally numbered case; loads and generators are not part of it).
bparts = {};
for k = 1:rows(r.branch)
  is_trafo = (r.branch(k, 9) ~= 0 && r.branch(k, 9) ~= 1) || r.branch(k, 10) ~= 0;
  bparts{end+1} = sprintf(['{"f_bus":%d,"t_bus":%d,"br_status":%d,"transformer":%s,' ...
                           '"pf_mw":%.15g,"qf_mvar":%.15g,"pt_mw":%.15g,"qt_mvar":%.15g}'], ...
                          r.branch(k, 1), r.branch(k, 2), r.branch(k, 11), ...
                          ifelse_str(is_trafo, 'true', 'false'), ...
                          r.branch(k, 14), r.branch(k, 15), r.branch(k, 16), r.branch(k, 17));
end
ri = ext2int(r);
Ybus = makeYbus(ri.baseMVA, ri.bus, ri.branch);
[yi, yj, yv] = find(Ybus);
bus_ids = ri.order.bus.i2e(ri.bus(:, 1));
ybus_json = sprintf('{"bus_ids":[%s],"rows":[%s],"cols":[%s],"real":[%s],"imag":[%s]}', ...
                    join_num(bus_ids, '%d'), join_num(yi, '%d'), join_num(yj, '%d'), ...
                    join_num(real(yv), '%.17g'), join_num(imag(yv), '%.17g'));

printf(['{"case":"%s","success":%d,"baseMVA":%.12g,"slack_p_mw":%.12g,"slack_q_mvar":%.12g,' ...
        '"bus":[%s],"branch":[%s],"ybus":%s}\n'], ...
       name, r.success, r.baseMVA, slack_p, slack_q, strjoin(parts, ','), strjoin(bparts, ','), ybus_json);
