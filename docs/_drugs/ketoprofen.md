---
layout: default
title: Ketoprofen
parent: Model Prediction Only (L5)
nav_order: 252
evidence_level: L5
indication_count: 9
last_modified_at: 2026-11-24
monitor_inn: "KETOPROFEN"
predicted_indications: ["acromesomelic dysplasia, Hunter-Thompson type", "brachyolmia-amelogenesis imperfecta syndrome", "myosclerosis", "brachyolmia", "colobomatous microphthalmia-rhizomelic dysplasia syndrome", "brachydactyly-syndactyly syndrome", "pseudoachondroplasia", "WHIM syndrome", "juvenile arthritis due to defect in LACC1"]
description: "Ketoprofen: predicted new indication Acromesomelic dysplasia, Hunter-Thompson type (evidence level L5). In New Zealand: not on the Pharmac Schedule in this data"
---

# Ketoprofen
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **9** 
{: .fs-6 .fw-300 }

---

## Table of Contents
{: .no_toc .text-delta }

1. TOC
{:toc}

---

<div id="pharmacist" markdown="1">

## Pharmacist Assessment Report

</div>

## Ketoprofen: Acromesomelic dysplasia, Hunter-Thompson type
{: .text-alpha }

## One-Sentence Summary

Ketoprofen is a non-steroidal anti-inflammatory drug (NSAID), originally used for rheumatoid arthritis, osteoarthritis and other joint disorders.
The TxGNN model predicts it may be effective for **acromesomelic dysplasia, Hunter-Thompson type**, but there are currently **0 clinical trials** and **0 publications** supporting this direction. The prediction rests on model output alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Acromesomelic dysplasia, Hunter-Thompson type |
| TxGNN Prediction Score | 0.9998 |
| Evidence Level | L5 |
| New Zealand Market Status | Not listed on the Pharmac Pharmaceutical Schedule (Community Medicines) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 0 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Clinical Pharmacology section of the US FDA-approved prescribing information for ketoprofen: "In anti-inflammatory models ketoprofen has been shown to have inhibitory effects on prostaglandin and leukotriene synthesis, to have antibradykinin activity, as well as to have lysosomal membrane-stabilizing action. However, its mode of action, like that of other non-steroidal anti-inflammatory drugs, is not fully understood." ([DailyMed: Orudis (ketoprofen) prescribing information, Allegis Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=47d0b808-7142-c7a9-e063-6394a90a6e0d), label version 2026-01-07; accessed 2026-11-20.) It is a member of the non-selective cyclooxygenase (COX) inhibitor class of NSAIDs. These drugs reduce prostaglandin synthesis, which relieves pain and inflammation in arthritis.

For this predicted indication, **no credible mechanistic link was identified**. Hunter-Thompson type acromesomelic dysplasia is a rare skeletal dysplasia caused by loss-of-function variants in *CDMP1/GDF5*, which affects BMP signalling. Ketoprofen has no known action on the GDF5/BMP pathway. The high score comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, such as shared skeletal and joint phenotype terms with ketoprofen's arthritis indications, not biological evidence. Symptomatic relief of joint pain is conceivable, but it would not modify the disease.

### Other Predictions Reviewed

Among the top 10 predictions, only two have a plausible, class-level rationale. Even for these, the evidence is for the NSAID class and not for ketoprofen specifically.

| Rank | Predicted Indication | Score | Assessment |
|---|---|---|---|
| 1 | Acromesomelic dysplasia, Hunter-Thompson type | 0.9998 | No mechanistic link |
| 2 | Brachyolmia-amelogenesis imperfecta syndrome | 0.9998 | No mechanistic link |
| 3 | Myosclerosis | 0.9998 | No direct link; at most symptomatic analgesia |
| 4 | Brachyolmia | 0.9998 | No mechanistic link |
| 5 | Colobomatous microphthalmia-rhizomelic dysplasia syndrome | 0.9998 | No mechanistic link |
| 6 | Brachydactyly-syndactyly syndrome | 0.9997 | No mechanistic link |
| 7 | Pseudoachondroplasia | 0.9995 | Weak and indirect; symptomatic only |
| 9 | WHIM syndrome | 0.9986 | No mechanistic link |
| 10 | Juvenile arthritis due to defect in LACC1 | 0.9974 | Indirect; symptomatic adjunct only; research question (L4) |

**Spondyloarthropathy** is the most credible candidate, but it is essentially an extension of ketoprofen's existing anti-inflammatory use and not novel repurposing.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

Not listed on the Pharmac Pharmaceutical Schedule (Community Medicines) used for this report.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-ketoprofen-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for ketoprofen. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Ketoprofen capsules are rapidly and well-absorbed, with peak plasma levels occurring within 0.5 to 2 hours. Ketoprofen extended-release capsules are also well-absorbed from this dosage form, although an observable increase in plasma levels does not occur until approximately 2 to 3 hours after taking the formulation." |
| Elimination | "The plasma clearance of ketoprofen is approximately 0.08 L/kg/h with a V d of 0.1 L/kg after IV administration. The elimination half‑life of ketoprofen has been reported to be 2.05 ± 0.58 h (Mean ± S.D.) following IV administration, from 2 to 4 h following administration of ketoprofen capsules, and 5.4 ± 2.2 h after administration of ketoprofen 200 mg extended-release capsules." |

Source: [DailyMed: ketoprofen prescribing information, Mylan Pharmaceuticals Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=198a4140-f4c0-4478-9157-ee1d68d0bb96), label version 2024-07-15; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-ketoprofen-1 -->

## Safety Considerations

- **Contraindications and cautions suggested by the knowledge graph** (not taken from label text): hypertension and hypertensive disorders, liver failure, kidney disease, active peptic ulcer disease, blood coagulation disease, myocardial infarction and coronary thrombosis, cardiovascular and heart disease, hemoglobinopathy, and pyoureter.
- **Drug interactions**: 100 interactions were recorded. Among the 20 reviewed, most are Moderate. They include:
  - corticosteroids (hydrocortisone, dexamethasone, betamethasone, triamcinolone, budesonide)
  - acetylsalicylic acid
  - metformin
  - sulfonylureas (glimepiride, chlorpropamide)
  - mesalazine and balsalazide
  - naltrexone
  - potassium salts (potassium citrate, potassium bicarbonate)
  - bowel-preparation agents (picosulfuric acid, polyethylene glycol with electrolytes)

  Famotidine, ranitidine, cimetidine and linaclotide are Minor.

The package insert warnings and contraindications were not available for this report. Please refer to the package insert for authoritative safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The top prediction is supported only by a model score. The data compiled for this report do not support further investment in this indication.

<!-- review:begin nz-lic-20261031-ketoprofen-1 -->

> **Review correction (2026-10-31)**: Originally stated: "The top prediction is supported only by a model score. There are no clinical trials or publications, no plausible mechanistic link to the GDF5/BMP pathway, and the only New Zealand licence has been cancelled." Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-10-31). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261031-ketoprofen-1 -->

**To proceed, the following is needed:**
- Mechanism of action data for ketoprofen
- Package insert warnings and contraindications (a blocking gap for safety screening)
- A mechanistic or preclinical rationale for the predicted indication
- If a more plausible direction is wanted, a separate evaluation of spondyloarthropathy or LACC1-related juvenile arthritis, with a review of ketoprofen-specific evidence and the current New Zealand market situation

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-10-31 | Removed: "There are no clinical trials or publications, no plausible mechanistic link to the GDF5/BMP pathway, and the only New Zealand licence has be" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-20 | "Detailed mechanism of action data is not currently available for ketoprofen" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Orudis (ketoprofen) prescribing information, Allegis Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=47d0b808-7142-c7a9-e063-6394a90a6e0d) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Elimination), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: ketoprofen prescribing information, Mylan Pharmaceuticals Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=198a4140-f4c0-4478-9157-ee1d68d0bb96) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

