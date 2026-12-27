#!/usr/bin/env python3
"""生成 docs/architecture.drawio：Hermes Agent 三种部署形态测试架构图。"""
from html import escape
from pathlib import Path

cells = []
_id = [0]


def nid(p="c"):
    _id[0] += 1
    return f"{p}{_id[0]}"


def V(value, x, y, w, h, style, parent="1", cid=None):
    cid = cid or nid()
    cells.append(
        f'<mxCell id="{cid}" value="{escape(value, quote=True)}" style="{style}" vertex="1" parent="{parent}">'
        f'<mxGeometry x="{x}" y="{y}" width="{w}" height="{h}" as="geometry"/></mxCell>')
    return cid


def E(src, dst, style, pts=None, ex=None, en=None):
    cid = nid("e")
    s = style
    if ex:
        s += f"exitX={ex[0]};exitY={ex[1]};exitDx=0;exitDy=0;"
    if en:
        s += f"entryX={en[0]};entryY={en[1]};entryDx=0;entryDy=0;"
    geo = '<mxGeometry relative="1" as="geometry">'
    if pts:
        geo += '<Array as="points">' + "".join(f'<mxPoint x="{a}" y="{b}"/>' for a, b in pts) + "</Array>"
    geo += "</mxGeometry>"
    cells.append(f'<mxCell id="{cid}" style="{s}" edge="1" parent="1" source="{src}" target="{dst}">{geo}</mxCell>')


F = "fontFamily=Helvetica;"
TXT = "#232F3E"
CAT = {
    "aiml": ("#E0F2F1", "#16302D", "#01A88D", "AI/ML"),
    "compute": ("#FFF2E8", "#3A2A1C", "#ED7100", "Compute"),
    "containers": ("#FFF2E8", "#3A2A1C", "#ED7100", "Containers"),
    "net": ("#EDE7F6", "#2A2340", "#8C4FFF", "Networking"),
    "sec": ("#FFEBEE", "#3D1F24", "#DD344C", "Security"),
    "mgmt": ("#FCE4EC", "#3D1F2E", "#E7157B", "Management"),
}


def service(cat, label, res, x, y, catlabel=None, shape_direct=False):
    lf, df, stroke, default_label = CAT[cat]
    box = V(catlabel or default_label, x, y, 120, 120,
            f"rounded=1;arcSize=6;whiteSpace=wrap;html=1;container=1;collapsible=0;recursiveResize=0;"
            f"fillColor=light-dark({lf},{df});fillStyle=auto;strokeColor={stroke};verticalAlign=top;"
            f"fontSize=11;fontStyle=1;fontColor={stroke};{F}")
    if shape_direct:
        st = (f"sketch=0;outlineConnect=0;fontColor=light-dark({TXT},#E6E6E6);gradientColor=none;fillColor={stroke};"
              f"strokeColor=none;dashed=0;verticalLabelPosition=bottom;verticalAlign=top;align=center;html=1;"
              f"fontSize=11;aspect=fixed;pointerEvents=1;shape=mxgraph.aws4.{res};{F}")
    else:
        st = (f"sketch=0;outlineConnect=0;fontColor=light-dark({TXT},#E6E6E6);gradientColor=none;fillColor={stroke};"
              f"strokeColor=#ffffff;dashed=0;verticalLabelPosition=bottom;verticalAlign=top;align=center;html=1;"
              f"fontSize=11;aspect=fixed;shape=mxgraph.aws4.resourceIcon;resIcon=mxgraph.aws4.{res};{F}")
    V(label, 38, 22, 44, 44, st, parent=box)
    return box


def group(label, x, y, w, h, stroke="#5A6C86", dashed=True, grIcon=None, bold=True):
    if grIcon:
        st = (f"points=[];outlineConnect=0;gradientColor=none;html=1;whiteSpace=wrap;fontSize=12;fontStyle=1;"
              f"container=1;pointerEvents=0;collapsible=0;recursiveResize=0;shape=mxgraph.aws4.group;"
              f"grIcon=mxgraph.aws4.{grIcon};strokeColor={stroke};fillColor=none;verticalAlign=top;align=left;"
              f"spacingLeft=30;fontColor={stroke};dashed=0;{F}")
    else:
        st = (f"rounded=1;arcSize=2;fillColor=none;strokeColor={stroke};dashed={1 if dashed else 0};verticalAlign=top;"
              f"align=left;spacingLeft=10;spacingTop=4;fontStyle={1 if bold else 0};fontSize=12;fontColor={stroke};"
              f"whiteSpace=wrap;html=1;container=0;{F}")
    return V(label, x, y, w, h, st)


def note(text, x, y, w, h, fill="light-dark(#FFFFFF,#1E2630)", stroke="#5A6C86", size=11, align="left"):
    return V(text, x, y, w, h,
             f"rounded=1;arcSize=6;whiteSpace=wrap;html=1;fillColor={fill};fillStyle=auto;strokeColor={stroke};"
             f"fontSize={size};fontColor=light-dark({TXT},#E6E6E6);align={align};verticalAlign=middle;spacingLeft=8;spacingRight=6;{F}")


def badge(n, x, y):
    V(str(n), x, y, 28, 28,
      f"ellipse;whiteSpace=wrap;html=1;aspect=fixed;fillColor=#007CBD;strokeColor=none;fontColor=#FFFFFF;"
      f"fontSize=13;fontStyle=1;{F}")


SOLID = (f"edgeStyle=orthogonalEdgeStyle;rounded=1;html=1;strokeColor=light-dark(#232F3E,#C8CED6);strokeWidth=1.5;"
         f"endArrow=block;endFill=1;labelBackgroundColor=none;{F}")
DASH = SOLID + "dashed=1;dashPattern=6 4;"

