---
layout: default
title: Prednisolone Acetate
parent: Model Prediction Only (L5)
nav_order: 378
evidence_level: L5
indication_count: 10
last_modified_at: 2026-11-25
monitor_inn: "PREDNISOLONE ACETATE"
predicted_indications: ["chronic follicular conjunctivitis", "parasitic conjunctivitis", "conjunctival folliculosis", "serous conjunctivitis except viral", "papillary conjunctivitis", "Angelucci syndrome", "pseudomembranous conjunctivitis", "acute hemorrhagic conjunctivitis", "vernal conjunctivitis", "postinfectious vasculitis"]
description: "Prednisolone Acetate: predicted new indication Chronic follicular conjunctivitis (evidence level L5). In New Zealand: 3 Pharmac Schedule items"
---

# Prednisolone Acetate
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **10** 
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

## Prednisolone Acetate: Chronic follicular conjunctivitis
{: .text-alpha }

## One-Sentence Summary

Prednisolone acetate is a topical ophthalmic corticosteroid, originally used for uveitis and other inflammatory eye conditions such as conjunctivitis and iridocyclitis.
The TxGNN model predicts it may be effective for **chronic follicular conjunctivitis**, but this is a **model prediction only**, with **no clinical trials and no publications** found for this specific condition.
Among the other predicted conditions, papillary conjunctivitis and vernal conjunctivitis have some indirect supporting material, mostly concerning other corticosteroids or other drug classes.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Chronic follicular conjunctivitis |
| TxGNN Prediction Score | 0.9974 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (3 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 3 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for prednisolone acetate: "Prednisolone is a synthetic adrenocortical steroid drug with predominantly glucocorticoid properties. Some of these properties reproduce the physiological actions of endogenous glucocorticosteroids, but others do not necessarily reflect any of the adrenal hormones' normal functions; they are seen only after administration of large therapeutic doses of the drug." ([DailyMed: Orapred Odt (prednisolone sodium phosphate) prescribing information, Advanz Pharma (US) Corp.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1e379543-c4cf-4e72-953b-db15b7f0c2a1), label version 2025-06-03; accessed 2026-11-19.) Based on known information, prednisolone acetate is a topical corticosteroid. Its efficacy in ocular inflammation, including uveitis and conjunctivitis, is the basis of its original indications. Mechanistically, it may be applicable to chronic follicular conjunctivitis because corticosteroids reduce inflammation on the ocular surface.

The original indications already include conjunctivitis and blepharoconjunctivitis, so the predicted indication is close to the existing ones. This closeness is why the prediction is plausible, but it also means the model may simply be extending known uses rather than finding a new one. No trial or publication directly tests prednisolone acetate in chronic follicular conjunctivitis.

Several other predictions need caution because corticosteroids may be harmful in the underlying cause:
- **Parasitic conjunctivitis**: steroids may worsen the infection without antiparasitic treatment.
- **Acute hemorrhagic conjunctivitis**: usually viral and self-limiting, and steroids may prolong viral shedding.
- **Conjunctival folliculosis**: often benign and self-limited, so benefit is doubtful.
- **Postinfectious vasculitis**: topical ophthalmic dosing gives limited systemic exposure, so the mechanistic fit is weak.

### Other Predicted Indications (Summary)

| Rank | Predicted Disease | TxGNN Score | Evidence Level | Recommendation |
|------|------|------|------|------|
| 1 | Chronic follicular conjunctivitis | 0.9974 | L5 | Hold |
| 2 | Parasitic conjunctivitis | 0.9974 | L5 | Hold |
| 3 | Conjunctival folliculosis | 0.9974 | L5 | Hold |
| 4 | Serous conjunctivitis except viral | 0.9974 | L5 | Hold |
| 5 | Papillary conjunctivitis | 0.9972 | L4 | Research Question |
| 6 | Angelucci syndrome | 0.9972 | L5 | Hold |
| 7 | Pseudomembranous conjunctivitis | 0.9971 | L5 | Research Question |
| 8 | Acute hemorrhagic conjunctivitis | 0.9970 | L5 | Hold |
| 9 | Vernal conjunctivitis | 0.9958 | L4 | Research Question |
| 10 | Postinfectious vasculitis | 0.9944 | L5 | Hold |

## Clinical Trial Evidence

Currently no related clinical trials are registered for the top predicted indication, chronic follicular conjunctivitis.

For other predicted indications, the following trials were found. Both are only indirectly relevant:

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT01437982](https://clinicaltrials.gov/study/NCT01437982) | Phase 4 | Completed | 140 | Post-marketing surveillance of loteprednol (Lotemax) 0.5% for adverse events (papillary conjunctivitis). This is a different corticosteroid, so it gives class-level information only. |
| [NCT04705584](https://clinicaltrials.gov/study/NCT04705584) | Not applicable | Unknown | 180 | Cyclosporine A 2% vs tacrolimus 0.3% in resistant spring catarrh (vernal conjunctivitis), as an alternative to steroids. It does not clearly test prednisolone acetate. |

## Literature Evidence

No literature is available for chronic follicular conjunctivitis. The most relevant publications found for other predicted indications are below:

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [24055903](https://pubmed.ncbi.nlm.nih.gov/24055903/) | 2013 | RCT (experimental model) | Cornea | Compared cyclosporine A 0.05% and 2%, epinastine 0.05% and prednisolone acetate 1% in an experimental allergic conjunctivitis model (vernal conjunctivitis). |
| [26984315](https://pubmed.ncbi.nlm.nih.gov/26984315/) | 2016 | Review | Advances in Therapy | Topical corticosteroids are highly effective for ocular inflammation, but they carry a risk of raised intraocular pressure. Discusses loteprednol etabonate. |
| [18020605](https://pubmed.ncbi.nlm.nih.gov/18020605/) | 1998 | Review | BioDrugs | Clinical potential of loteprednol etabonate, a "soft" corticosteroid designed to limit systemic adverse effects. |
| [15523196](https://pubmed.ncbi.nlm.nih.gov/15523196/) | 2004 | Review | Current Opinion in Ophthalmology | Review of ocular manifestations and management of graft versus host disease (pseudomembranous conjunctivitis). |
| [9713785](https://pubmed.ncbi.nlm.nih.gov/9713785/) | 1998 | Cohort | Journal of Glaucoma | Intraocular pressure changes during long-term loteprednol etabonate use. |
| [12931748](https://pubmed.ncbi.nlm.nih.gov/12931748/) | 2003 | Cohort | Asian Pacific Journal of Allergy and Immunology | Treatment outcomes in Thai patients with vernal keratoconjunctivitis. Severe cases received topical corticosteroids. |
| [29260110](https://pubmed.ncbi.nlm.nih.gov/29260110/) | 2017 | Cohort | American Journal of Ophthalmology Case Reports | Surgical excision of giant papillae in medically refractory giant papillary conjunctivitis. |
| [32621983](https://pubmed.ncbi.nlm.nih.gov/32621983/) | 2020 | Case report | Journal of AAPOS | Mycoplasma-induced rash and mucositis with pseudomembrane formation, treated with topical prednisolone acetate among other agents. |
| [21434554](https://pubmed.ncbi.nlm.nih.gov/21434554/) | 2011 | Case report | Indian Journal of Tuberculosis | Primary conjunctival tuberculosis initially misdiagnosed as allergic conjunctivitis and treated with prednisolone acetate 1%, with no improvement. |
| [40248181](https://pubmed.ncbi.nlm.nih.gov/40248181/) | 2025 | Case report | Beyoglu Eye Journal | Refractory ligneous conjunctivitis responding to topical allogeneic serum drops. |

Most of these publications concern other corticosteroids (loteprednol) or other drug classes (cyclosporine), so they are indirect evidence for prednisolone acetate.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 317659 | Redipred | Prednisolone | Oral liq 5 mg per ml | Yes |
| 2501511 | Prednisolone-AFT | Prednisolone acetate | Eye drops 1% | Yes |
| 260533 | Pred Forte | Prednisolone acetate | Eye drops 1% | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

The prednisolone acetate items on record are eye drops 1%; the table also lists an oral prednisolone liquid.

<!-- review:begin nz-lic-20261125-prednisolone_acetate-1 -->

> **Review correction (2026-11-25)**: Originally stated: "Only the ophthalmic route (eye drops 1%) is on record." Corrected: the Pharmac Schedule items collected for this page also include an oral prednisolone liquid (Redipred); the sentence said only the ophthalmic route was on record. The prednisolone sodium phosphate eye drops originally collected (Minims Prednisolone) are a different ester and have been removed. The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule, Community Medicines (CPSReporting.xlsx)](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261125-prednisolone_acetate-1 -->

<!-- review:begin nz-pk-20261224-prednisolone_acetate-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for prednisolone acetate (listed in the United States as prednisolone sodium phosphate). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Oral administration of single doses of 30 mg prednisolone base equivalent of Prednisolone Sodium Phosphate Orally Disintegrating Tablets, and Pediapred Solution to 21 adult volunteers yielded comparable pharmacokinetic data: Table 1." |
| Metabolism | "Prednisolone is reported to be metabolized mainly in the liver and excreted in the urine as sulfate and glucuronide conjugates." |
| Excretion | "Prednisolone is eliminated from the plasma with a mean (± SD) half-life of 2.6 (± 0.27) hours. Special Populations The systemic availability, metabolism and elimination of prednisolone after administration of single weight-based doses (0.8 mg/kg) of intravenous (IV) prednisolone and oral prednisone were reported in a small study of 19 younger (23 to 34 years) and 12 geriatric (65 to 89 years) subjects." |

Source: [DailyMed: Prednisolone Sodium Phosphate Odt (prednisolone sodium phosphate) prescribing information, Ingenus Pharmaceuticals, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=ebbc1751-9381-4db1-89ff-ae5a2963fb2c), label version 2024-04-18; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-prednisolone_acetate-1 -->

<!-- review:begin nz-lsmpc-20261225-prednisolone_acetate-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Prednisolone-AFT, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Prednisolone-AFT 1% is indicated for the treatment of steroid-responsive inflammation of the palpebral and bulbar conjunctiva, cornea, and anterior segment of the globe.

Source: [Prednisolone-AFT — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/p/PrednisoloneAFTDrops.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2501511; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-prednisolone_acetate-1 -->

## Safety Considerations

Package insert warnings and contraindications could not be retrieved for this report. Please refer to the package insert for safety information.

- **Conditions linked to contraindication in the knowledge graph** (not taken from label text):
  - Eye conditions: herpes simplex virus keratitis, open-angle glaucoma, ocular hypertension, eye infectious disease, fungal infection of eye, viral eye infection, ocular tuberculosis, corneal pigmentation, conjunctivitis (disease)
  - Metabolic and other conditions: diabetes mellitus, diabetic ketoacidosis, inherited porphyria, porphyrin metabolism disease, porphyria, G6PD deficiency, glycogen storage disease, cystinuria, galactosemia
- **Class concern**: The literature highlights steroid-induced intraocular pressure elevation with long-term topical corticosteroid use.
- **Infection risk**: Steroids may worsen parasitic, viral or tuberculous eye disease. This matters for several predicted indications, such as parasitic and acute hemorrhagic conjunctivitis.
- **Drug interactions**: No interaction data were found.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The top prediction, chronic follicular conjunctivitis, rests on the model score alone (L5), with no trials or literature. The only partial support, for papillary and vernal conjunctivitis, comes from studies of other drugs.

**To proceed, the following is needed:**
- Package insert warnings and contraindications from Medsafe, which is a blocking gap for safety screening
- Mechanism of action data from DrugBank
- Direct clinical evidence for prednisolone acetate in chronic follicular conjunctivitis, or in papillary or vernal conjunctivitis
- Clarification of the approved indication text, to confirm that a marketed product is available
- A safety plan for steroid-induced IOP elevation and for ruling out infectious causes before use

<!-- review:begin nz-lic-20261106-prednisolone_acetate-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Clarification of the cancelled licence status and the approved indication text, to confirm that a marketed product is available" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-prednisolone_acetate-1 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "the cancelled licence status and" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Orapred Odt (prednisolone sodium phosphate) prescribing information, Advanz Pharma (US) Corp.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1e379543-c4cf-4e72-953b-db15b7f0c2a1) |
| 2026-11-25 | "Only the ophthalmic route" → acetate items are eye drops; an oral prednisolone liquid is also listed | Corrected | [Pharmac Pharmaceutical Schedule, Community Medicines (CPSReporting.xlsx)](https://schedule.pharmac.govt.nz/) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Prednisolone Sodium Phosphate Odt (prednisolone sodium phosphate) prescribing information, Ingenus Pharmaceuticals, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=ebbc1751-9381-4db1-89ff-ae5a2963fb2c) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Prednisolone-AFT added as a quotation | Added a sourced section | [Prednisolone-AFT — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/p/PrednisoloneAFTDrops.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

